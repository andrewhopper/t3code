# File UUID: ef78b65a-1aaa-4c24-93ca-117b13f97f6a
"""The agent T3 Code starts: a stdio ACP agent that is really a tunnel over the Overwatch bus.

T3 spawns this exactly as it spawns ``claude-code-acp`` or ``kiro-cli acp`` (it is registered as a
local ACP agent, see apps/server/src/provider/overwatch.ts). Nothing runs here: every JSON-RPC
frame T3 writes is published to ``t3acp.down.<tunnel>``, and every frame an execution node
publishes on ``t3acp.up.<tunnel>`` is written back to T3. The agent process, its tool calls and
its files live on the execution node, under that node's Overwatch.

Env:
  OVERWATCH_BUS_PUB / OVERWATCH_BUS_SUB   the shared bus (default: the local Overwatch bus)
  T3_OVERWATCH_NODE                       which execution node to use (default: any)
  T3_OVERWATCH_OPEN_TIMEOUT               seconds to wait for a node to answer (default 20)

Provisional: the topic contract in ``t3_overwatch/__init__.py`` is this repo's own; it moves to
Overwatch's canonical IPC spec once that is published.
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import socket
import sys
import uuid
from typing import Any

from overwatch_broker import paths
from overwatch_broker.message import Message
from overwatch_broker.publisher import Publisher
from overwatch_broker.subscriber import Subscriber

from . import TOPIC_CLOSE, TOPIC_DOWN, TOPIC_OPEN, TOPIC_UP
from .mcp_proxy import TOPIC_MCP_UP, LocalMcpServers, swap_mcp_servers

log = logging.getLogger("t3_overwatch.bridge")


class Bridge:
    def __init__(self) -> None:
        self.tunnel = uuid.uuid4().hex
        self.node = os.environ.get("T3_OVERWATCH_NODE") or "any"
        self.open_timeout = float(os.environ.get("T3_OVERWATCH_OPEN_TIMEOUT") or 20)
        self.pub = Publisher(os.environ.get("OVERWATCH_BUS_PUB") or paths.default_pub_endpoint())
        self.sub = Subscriber(os.environ.get("OVERWATCH_BUS_SUB") or paths.default_sub_endpoint())
        self.opened = asyncio.Event()
        self.done = asyncio.Event()
        self.exit_code = 0
        self.out = sys.stdout.buffer
        self.mcp_specs: dict[str, dict[str, Any]] = {}
        self.mcp = LocalMcpServers(self.pub, self.mcp_specs)

    async def on_up(self, msg: Message) -> None:
        data = msg.data
        if data.get("opened"):
            if not self.opened.is_set():
                log.info("tunnel %s served by node %s (%s)", self.tunnel, data.get("node"),
                         data.get("host"))
                self.opened.set()
        elif data.get("closed"):
            log.info("execution node closed the tunnel: %s", data.get("reason"))
            self.exit_code = 0 if data.get("reason") in (None, "exit 0") else 1
            self.done.set()
        elif isinstance(data.get("frame"), dict):
            self.out.write((json.dumps(data["frame"], separators=(",", ":")) + "\n").encode())
            self.out.flush()

    async def open(self) -> None:
        hello = {"tunnel": self.tunnel, "node": self.node,
                 "client": {"name": "t3code", "host": socket.gethostname(), "pid": os.getpid()}}
        deadline = asyncio.get_running_loop().time() + self.open_timeout
        while not self.opened.is_set():  # ZeroMQ drops early messages, so ask until answered
            if asyncio.get_running_loop().time() > deadline:
                raise TimeoutError(f"no Overwatch execution node ({self.node}) answered "
                                   f"within {self.open_timeout:.0f}s")
            await self.pub.apublish(TOPIC_OPEN, hello)
            try:
                await asyncio.wait_for(self.opened.wait(), 0.5)
            except TimeoutError:
                pass

    async def pump_stdin(self) -> None:
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=16 * 1024 * 1024)
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
        while line := await reader.readline():
            try:
                frame: Any = json.loads(line)
            except ValueError:
                log.warning("T3 wrote a non-JSON line; dropped")
                continue
            if isinstance(frame, dict) and frame.get("method") == "session/new":
                frame = {**frame, "params": swap_mcp_servers(frame.get("params") or {},
                                                             self.tunnel, self.mcp_specs)}
            await self.opened.wait()
            await self.pub.apublish(TOPIC_DOWN + self.tunnel, {"frame": frame})
        await self.pub.apublish(TOPIC_CLOSE + self.tunnel, {})
        self.done.set()

    async def run(self) -> int:
        await self.pub.aconnect(settle=0.2)
        self.sub.subscribe(TOPIC_UP + self.tunnel, self.on_up)
        self.sub.subscribe(TOPIC_MCP_UP + self.tunnel + ".", self.mcp.on_up)
        listener = asyncio.create_task(self.sub.run())
        await self.sub.wait_ready()
        stdin = asyncio.create_task(self.pump_stdin())
        try:
            await self.open()
            await self.done.wait()
        except TimeoutError as exc:
            log.error("%s", exc)
            self.exit_code = 2
        finally:
            for t in (stdin, listener):
                t.cancel()
            await self.mcp.close()
            await self.sub.close()
            await self.pub.aclose()
        return self.exit_code


def main() -> int:
    logging.basicConfig(level=os.environ.get("T3_OVERWATCH_LOG", "INFO"), stream=sys.stderr,
                        format="%(asctime)s t3-overwatch-bridge %(levelname)s %(message)s")
    try:
        return asyncio.run(Bridge().run())
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
