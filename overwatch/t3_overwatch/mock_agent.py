# File UUID: d6b4cf11-ae28-4e1f-ac66-9c683389e2b6
"""A scripted ACP agent (stdio, JSON-RPC lines) for runs without a model key.

Each prompt: one message chunk, one ``execute`` tool call that asks the client for permission,
the command's output if allowed, then a closing message naming the host it ran on. The
command (default ``uname -n && pwd``) runs on the machine this agent runs on, which is the
Overwatch execution node, not the T3 host.

    T3_MOCK_COMMAND   the shell command the tool call runs
"""
from __future__ import annotations

import itertools
import json
import os
import socket
import subprocess
import sys
from typing import Any

COMMAND = os.environ.get("T3_MOCK_COMMAND", "uname -n && pwd")
_ids = itertools.count(1)
_sessions: dict[str, str] = {}


def send(obj: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps({"jsonrpc": "2.0", **obj}) + "\n")
    sys.stdout.flush()


def update(session_id: str, upd: dict[str, Any]) -> None:
    send({"method": "session/update", "params": {"sessionId": session_id, "update": upd}})


def text(session_id: str, chunk: str) -> None:
    update(session_id, {"sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": chunk}})


def read() -> dict[str, Any] | None:
    line = sys.stdin.readline()
    if not line:
        return None
    line = line.strip()
    return json.loads(line) if line else {}


def request(method: str, params: dict[str, Any]) -> Any:
    """Send a request to the client and wait for its answer, answering nothing else meanwhile."""
    rid = f"agent-{next(_ids)}"
    send({"id": rid, "method": method, "params": params})
    while True:
        msg = read()
        if msg is None:
            raise SystemExit(0)
        if msg.get("id") == rid and "method" not in msg:
            return msg.get("result")
        if "method" in msg and "id" in msg:
            send({"id": msg["id"], "error": {"code": -32000, "message": "busy in a turn"}})


def prompt(params: dict[str, Any]) -> dict[str, Any]:
    sid = params["sessionId"]
    cwd = _sessions.get(sid, os.getcwd())
    text(sid, "Checking where I am running. ")
    tool_id = f"tool-{next(_ids)}"
    call = {"toolCallId": tool_id, "title": f"Run `{COMMAND}`", "kind": "execute",
            "status": "pending", "rawInput": {"command": COMMAND}}
    update(sid, {"sessionUpdate": "tool_call", **call})
    answer = request("session/request_permission", {
        "sessionId": sid, "toolCall": call,
        "options": [{"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "reject", "name": "Reject", "kind": "reject_once"}],
    }) or {}
    outcome = answer.get("outcome") or {}
    if outcome.get("outcome") != "selected" or outcome.get("optionId") != "allow":
        update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": tool_id, "status": "failed"})
        text(sid, "The command was not allowed, so nothing ran.")
        return {"stopReason": "end_turn"}
    update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": tool_id, "status": "in_progress"})
    out = subprocess.run(COMMAND, shell=True, cwd=cwd, capture_output=True, text=True, timeout=30)
    output = (out.stdout + out.stderr).strip()
    update(sid, {"sessionUpdate": "tool_call_update", "toolCallId": tool_id,
                 "status": "completed" if out.returncode == 0 else "failed",
                 "content": [{"type": "content", "content": {"type": "text", "text": output}}]})
    text(sid, f"Done. This turn ran on {socket.gethostname()} in {cwd}.")
    return {"stopReason": "end_turn"}


def main() -> int:
    while True:
        msg = read()
        if msg is None:
            return 0
        method, mid, params = msg.get("method"), msg.get("id"), msg.get("params") or {}
        if method is None or mid is None:
            continue  # responses we did not wait for, and notifications such as session/cancel
        if method == "initialize":
            result: Any = {
                "protocolVersion": params.get("protocolVersion", 1),
                "agentCapabilities": {"loadSession": False},
                "agentInfo": {"name": "t3-overwatch-mock", "version": "0.1.0"},
                "authMethods": [],
            }
        elif method == "session/new":
            sid = f"ow-{os.getpid()}-{next(_ids)}"
            _sessions[sid] = params.get("cwd") or os.getcwd()
            result = {"sessionId": sid}
        elif method == "session/prompt":
            result = prompt(params)
        else:
            send({"id": mid, "error": {"code": -32601, "message": f"{method} not supported"}})
            continue
        send({"id": mid, "result": result})


if __name__ == "__main__":
    raise SystemExit(main())
