# File UUID: d00e15f8-472c-448b-b633-47450da2182c
"""The two contracts an Overwatch harness uses, stdlib only (same as the Hermes plugin).

* Observe: Claude-Code-shaped hook payloads piped to ``ow-broker-hook`` with
  ``OVERWATCH_SOURCE=t3code``; overwatchd tracks the session and its tool calls.
* Gate: ``agentd/v1`` over the node's unix socket; ``status`` says whether the e-stop is latched.
"""
from __future__ import annotations

import json
import logging
import os
import queue
import shutil
import socket
import subprocess
import sys
import threading
from pathlib import Path
from typing import Any

from . import SOURCE

log = logging.getLogger("t3_overwatch.node_api")

PROTOCOL = "agentd/v1"
MAX_FIELD = 2000


def agentd_socket() -> str:
    """Same rule as overwatch_broker.paths.agentd_socket (RFC 0008 §2.2)."""
    if env := os.environ.get("OCP_AGENTD_SOCKET"):
        return env
    if home := os.environ.get("OVERWATCH_HOME"):
        return str(Path(home) / "agentd.sock")
    if sys.platform == "darwin":
        return str(Path.home() / "Library" / "Application Support" / "ocp" / "agentd.sock")
    if xdg := os.environ.get("XDG_RUNTIME_DIR"):
        return str(Path(xdg) / "ocp" / "agentd.sock")
    return str(Path.home() / ".local" / "state" / "overwatch" / "agentd.sock")


def _frame(obj: dict[str, Any]) -> bytes:
    body = json.dumps(obj, separators=(",", ":")).encode()
    return len(body).to_bytes(4, "big") + body


def _read_frame(sock: socket.socket) -> dict[str, Any] | None:
    def exact(n: int) -> bytes | None:
        buf = bytearray()
        while len(buf) < n:
            chunk = sock.recv(n - len(buf))
            if not chunk:
                return None
            buf.extend(chunk)
        return bytes(buf)

    head = exact(4)
    if head is None:
        return None
    body = exact(int.from_bytes(head, "big"))
    return json.loads(body) if body else None


def agentd(op: str, timeout: float = 1.5, **fields: Any) -> dict[str, Any]:
    """One agentd/v1 request: hello, then op. Raises OSError if overwatchd isn't there."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
        s.settimeout(timeout)
        s.connect(agentd_socket())
        s.sendall(_frame({
            "ocp": PROTOCOL, "op": "hello", "id": "1", "accept": [PROTOCOL],
            "client": {"name": "t3-overwatch-exec-node", "version": "0.1.0"},
        }))
        hello = _read_frame(s)
        if not hello or not hello.get("ok"):
            raise OSError(f"agentd hello failed: {hello}")
        s.sendall(_frame({"ocp": PROTOCOL, "op": op, "id": "2", **fields}))
        resp = _read_frame(s)
        if resp is None:
            raise OSError("agentd closed the connection")
        return resp


def estop_block_message() -> str | None:
    """A block message while the node's e-stop is latched, else None."""
    on_error = os.environ.get("OVERWATCH_GATE_ON_ERROR", "allow")
    try:
        status = agentd("status")
    except (OSError, ValueError) as exc:
        if on_error == "block":
            return f"Overwatch could not be reached ({exc}); tool calls are blocked."
        return None
    estop = status.get("estop") or {}
    if estop.get("latched"):
        return (
            f"Overwatch e-stop {estop.get('estopId') or '?'} is latched on this node "
            f"({estop.get('reason') or 'no reason given'}). The tool call was blocked; nothing ran."
        )
    return None


def clip(value: Any) -> Any:
    text = value if isinstance(value, str) else json.dumps(value, default=str)
    return text if len(text) <= MAX_FIELD else text[:MAX_FIELD] + "…"


class HookEmitter:
    """Sends hook payloads to ow-broker-hook in order, off the caller's thread."""

    def __init__(self, cmd: list[str] | None = None) -> None:
        raw = os.environ.get("OVERWATCH_HOOK_CMD")
        found = shutil.which("ow-broker-hook")
        self.cmd = cmd or (raw.split() if raw else ([found] if found else None))
        self.q: queue.Queue[dict[str, Any] | None] = queue.Queue()
        self.sent = 0
        if self.cmd is None:
            log.warning("ow-broker-hook not found; sessions are not reported to Overwatch")
            return
        threading.Thread(target=self._run, name="overwatch-hooks", daemon=True).start()

    def emit(self, event: str, session_id: str, cwd: str, **extra: Any) -> None:
        if self.cmd is None:
            return
        self.q.put({
            "session_id": session_id, "hook_event_name": event, "cwd": cwd,
            **{k: v for k, v in extra.items() if v not in (None, "")},
        })

    def flush(self, timeout: float = 5.0) -> None:
        if self.cmd is None:
            return
        done = threading.Event()
        self.q.put({"__flush__": done})
        done.wait(timeout)

    def _run(self) -> None:
        env = {**os.environ, "OVERWATCH_SOURCE": SOURCE}
        while True:
            item = self.q.get()
            if item is None:
                return
            if "__flush__" in item:
                item["__flush__"].set()
                continue
            try:
                subprocess.run(self.cmd or [], input=json.dumps(item, default=str), text=True,
                               env=env, timeout=5, check=False, capture_output=True)
                self.sent += 1
            except Exception as exc:  # telemetry never breaks the agent
                log.debug("ow-broker-hook failed: %s", exc)
