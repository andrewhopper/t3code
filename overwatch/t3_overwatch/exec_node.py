# File UUID: 3828fd4c-8827-4bf6-b602-f96669f8f7d7
"""Execution node: runs T3's agent processes on this host, under this host's Overwatch.

    python -m t3_overwatch.exec_node --name node-a --workspace /srv/t3 -- <agent command...>

For each tunnel a T3 bridge opens on the bus, this starts one agent process (an ACP agent such
as ``claude-code-acp``, ``codex-acp``, ``kiro-cli acp``, or ``mock_agent.py``) and relays its
JSON-RPC frames. While relaying it:

* rewrites ``session/new`` ``cwd`` to this node's workspace (the T3 host's paths do not exist here;
  the T3 path is kept in ``_meta["t3/cwd"]``),
* reports the session to overwatchd (SessionStart, UserPromptSubmit, Pre/PostToolUse, Stop),
* answers ``session/request_permission`` itself with a reject while the node's e-stop is latched,
  so the tool never runs, and tells T3 why in the transcript.
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import socket
import sys
from pathlib import Path
from typing import Any

from overwatch_broker import paths
from overwatch_broker.message import Message
from overwatch_broker.publisher import Publisher
from overwatch_broker.subscriber import Subscriber

from . import TOPIC_CLOSE, TOPIC_DOWN, TOPIC_OPEN, TOPIC_UP
from .mcp_proxy import node_entry
from .node_api import HookEmitter, clip, estop_block_message

log = logging.getLogger("t3_overwatch.exec_node")

REJECT_KINDS = ("reject_once", "reject_always")


def prompt_text(params: dict[str, Any]) -> str:
    parts = params.get("prompt") or []
    return "".join(p.get("text", "") for p in parts if isinstance(p, dict))


class Tunnel:
    def __init__(self, node: ExecNode, tunnel: str, proc: asyncio.subprocess.Process) -> None:
        self.node = node
        self.id = tunnel
        self.proc = proc
        self.pending: dict[Any, str] = {}  # request id from T3 -> method
        self.cwd: dict[str, str] = {}  # ACP session id -> workspace path
        self.prompting: dict[Any, str] = {}  # session/prompt request id -> ACP session id
        self.verdicts: dict[str, str | None] = {}  # tool call id -> block message, None if allowed

    async def to_agent(self, frame: dict[str, Any]) -> None:
        assert self.proc.stdin
        self.proc.stdin.write((json.dumps(frame) + "\n").encode())
        await self.proc.stdin.drain()

    async def up(self, frame: dict[str, Any]) -> None:
        await self.node.pub.apublish(TOPIC_UP + self.id, {"frame": frame})

    # -- T3 -> agent ---------------------------------------------------------------------------

    async def down(self, frame: dict[str, Any]) -> None:
        method, mid, params = frame.get("method"), frame.get("id"), frame.get("params") or {}
        if method and mid is not None:
            self.pending[mid] = method
            if os.environ.get("T3_OVERWATCH_MCP_TRACE") and method not in ("session/prompt",):
                log.info("T3 request %s id=%r", method, mid)
            if method == "session/new":
                meta = dict(params.get("_meta") or {})
                meta["t3/cwd"] = params.get("cwd")
                params = {**params, "cwd": str(self.node.workspace), "_meta": meta}
                if os.environ.get("T3_OVERWATCH_MCP_TRACE"):
                    log.info("session/new mcpServers: %s", json.dumps([
                        {k: v for k, v in (m or {}).items() if k not in ("env", "headers")}
                        for m in params.get("mcpServers") or []])[:1500])
                if isinstance(params.get("mcpServers"), list):
                    params["mcpServers"] = [node_entry(s, self.node.pub_ep, self.node.sub_ep)
                                             for s in params["mcpServers"]]
                frame = {**frame, "params": params}
            elif method == "session/prompt":
                sid = str(params.get("sessionId"))
                self.prompting[mid] = sid
                self.node.hooks.emit("UserPromptSubmit", sid, self.cwd.get(sid, ""),
                                     prompt=clip(prompt_text(params)))
        await self.to_agent(frame)

    # -- agent -> T3 ---------------------------------------------------------------------------

    async def pump(self) -> None:
        assert self.proc.stdout
        while line := await self.proc.stdout.readline():
            try:
                frame = json.loads(line)
            except ValueError:
                log.warning("tunnel %s: agent wrote a non-JSON line; dropped", self.id)
                continue
            if await self.observe(frame):
                await self.up(frame)
        code = await self.proc.wait()
        await self.node.pub.apublish(TOPIC_UP + self.id, {"closed": True, "reason": f"exit {code}"})
        self.node.tunnels.pop(self.id, None)

    async def observe(self, frame: dict[str, Any]) -> bool:
        """Report what the frame shows; False when the node answered it itself."""
        hooks = self.node.hooks
        method, mid = frame.get("method"), frame.get("id")
        params = frame.get("params") or {}
        if method is None and mid is not None:  # a response to T3's request
            asked = self.pending.pop(mid, None)
            result = frame.get("result") or {}
            if os.environ.get("T3_OVERWATCH_MCP_TRACE") and (asked in ("initialize", None) or "error" in frame):
                log.info("response to %s: %s", asked, json.dumps(frame)[:800])
            if asked == "initialize":
                # T3 then sends its MCP server as a stdio entry, which mcp_proxy carries over the
                # bus to T3's own acp-mcp-bridge, instead of MCP-over-ACP / HTTP.
                for caps in ((result.get("agentCapabilities") or {}).get("mcpCapabilities"),  # v1
                             ((result.get("capabilities") or {}).get("session") or {}).get("mcp")):
                    if isinstance(caps, dict):
                        caps.pop("acp", None)
                        caps.pop("http", None)
            elif asked == "session/new" and result.get("sessionId"):
                sid = str(result["sessionId"])
                self.cwd[sid] = str(self.node.workspace)
                hooks.emit("SessionStart", sid, self.cwd[sid], node=self.node.name)
            elif asked == "session/prompt":
                sid = self.prompting.pop(mid, "")
                hooks.emit("Stop", sid, self.cwd.get(sid, ""), reason=result.get("stopReason"))
            return True
        if method == "session/update":
            sid = str(params.get("sessionId"))
            upd = params.get("update") or {}
            kind = upd.get("sessionUpdate")
            if kind == "tool_call":
                await self.gate(sid, upd)
            elif kind == "tool_call_update" and upd.get("status") in ("completed", "failed"):
                hooks.emit("PostToolUse", sid, self.cwd.get(sid, ""),
                           tool_use_id=upd.get("toolCallId"), status=upd.get("status"),
                           tool_response=clip(upd.get("content") or ""))
            return True
        if method == "session/request_permission" and mid is not None:
            sid = str(params.get("sessionId"))
            blocked = await self.gate(sid, params.get("toolCall") or {})
            if blocked is None:
                return True
            reject = next((o["optionId"] for o in params.get("options") or []
                           if o.get("kind") in REJECT_KINDS), None)
            outcome = ({"outcome": "selected", "optionId": reject} if reject
                       else {"outcome": "cancelled"})
            await self.to_agent({"jsonrpc": "2.0", "id": mid, "result": {"outcome": outcome}})
            await self.up({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": sid,
                "update": {"sessionUpdate": "agent_message_chunk",
                           "content": {"type": "text", "text": f"\n[Overwatch] {blocked}\n"}},
            }})
            return False
        return True

    async def gate(self, sid: str, call: dict[str, Any]) -> str | None:
        """Overwatch's verdict on a tool call, reported once per call (like the Hermes plugin).

        Checked when the agent announces the call and again when it asks to run it, so an e-stop
        latched in between still blocks. Tool calls an agent runs without asking are reported
        but cannot be stopped here.
        """
        tid = str(call.get("toolCallId") or "")
        before = self.verdicts.get(tid, "unseen")
        blocked = before if before not in ("unseen", None) else (
            await asyncio.to_thread(estop_block_message))
        if before == "unseen" or (before is None and blocked is not None):
            self.node.hooks.emit(
                "PreToolUse", sid, self.cwd.get(sid, ""), tool_name=call.get("title"),
                tool_input=call.get("rawInput") or {}, tool_use_id=tid or None,
                ocp_verdict="deny" if blocked else "allow", reason=blocked)
        self.verdicts[tid] = blocked
        return blocked

    async def close(self) -> None:
        if self.proc.returncode is None:
            if self.proc.stdin:
                self.proc.stdin.close()
            try:
                await asyncio.wait_for(self.proc.wait(), 3)
            except TimeoutError:
                self.proc.terminate()


class ExecNode:
    def __init__(self, a: argparse.Namespace) -> None:
        self.name = a.name
        self.workspace = Path(a.workspace).resolve()
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.agent = a.agent
        self.pub_ep, self.sub_ep = a.pub, a.sub
        self.pub = Publisher(a.pub)
        self.sub = Subscriber(a.sub)
        self.hooks = HookEmitter()
        self.tunnels: dict[str, Tunnel] = {}

    async def on_open(self, msg: Message) -> None:
        data = msg.data
        tunnel, target = str(data.get("tunnel")), data.get("node") or "any"
        if target not in ("any", self.name):
            return
        if tunnel not in self.tunnels:  # the bridge repeats `open` until it hears back
            proc = await asyncio.create_subprocess_exec(
                *self.agent, cwd=self.workspace, stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE, stderr=sys.stderr,
                env={**os.environ, "OVERWATCH_NODE": self.name},
                limit=16 * 1024 * 1024,
            )
            t = self.tunnels[tunnel] = Tunnel(self, tunnel, proc)
            asyncio.create_task(t.pump())
            log.info("tunnel %s opened for %s", tunnel, data.get("client"))
        await self.pub.apublish(TOPIC_UP + tunnel, {"opened": True, "node": self.name,
                                                    "host": socket.gethostname()})

    async def on_down(self, msg: Message) -> None:
        tunnel = msg.topic[len(TOPIC_DOWN):]
        t = self.tunnels.get(tunnel)
        if t is not None and isinstance(msg.data.get("frame"), dict):
            await t.down(msg.data["frame"])

    async def on_close(self, msg: Message) -> None:
        t = self.tunnels.pop(msg.topic[len(TOPIC_CLOSE):], None)
        if t is not None:
            await t.close()

    async def run(self) -> None:
        await self.pub.aconnect(settle=0.3)
        self.sub.subscribe(TOPIC_OPEN, self.on_open)
        self.sub.subscribe(TOPIC_DOWN, self.on_down)
        self.sub.subscribe(TOPIC_CLOSE, self.on_close)
        task = asyncio.create_task(self.sub.run())
        await self.sub.wait_ready()
        log.info("exec node %s ready (workspace %s, agent %s)", self.name, self.workspace,
                 " ".join(self.agent))
        print(f"ready {self.name}", flush=True)
        await task


def parse(argv: list[str] | None = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(prog="t3-overwatch-exec-node", description=__doc__.split("\n")[0])
    p.add_argument("--name", default=os.environ.get("OVERWATCH_NODE") or socket.gethostname())
    p.add_argument("--workspace", default=os.environ.get("T3_OVERWATCH_WORKSPACE") or os.getcwd())
    p.add_argument("--pub", default=os.environ.get("OVERWATCH_BUS_PUB") or paths.default_pub_endpoint())
    p.add_argument("--sub", default=os.environ.get("OVERWATCH_BUS_SUB") or paths.default_sub_endpoint())
    p.add_argument("agent", nargs=argparse.REMAINDER,
                   help="the ACP agent command (after --); default: the scripted mock agent")
    a = p.parse_args(argv)
    a.agent = [x for x in a.agent if x != "--"] or [
        sys.executable, "-I", str(Path(__file__).with_name("mock_agent.py"))]
    return a


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, stream=sys.stderr,
                        format="%(asctime)s exec-node %(levelname)s %(message)s")
    try:
        asyncio.run(ExecNode(parse(argv)).run())
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
