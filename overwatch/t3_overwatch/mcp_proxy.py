# File UUID: 6a1d4c2e-8b7f-4e3a-9c5d-2f1e0b9a7c64
"""T3's own MCP server, reached from an execution node over the Overwatch bus.

In ``session/new`` T3 hands the agent a stdio MCP server (``t3-code``): a local command
(``t3 acp-mcp-bridge``) that forwards MCP JSON-RPC to an HTTP endpoint on the T3 host's
localhost, with T3's bearer token in its env. On an execution node that command does not exist
and that address is the node itself, so the server fails to start.

Instead of moving the command or the token to the node, the frames move:

    agent --stdio--> mcp stub (node) --t3mcp.up.<ch>--> bridge (T3 host) --stdio--> T3's command
    agent <--stdio-- mcp stub (node) <-t3mcp.down.<ch>- bridge (T3 host) <--stdio-- T3's command

* The bridge (``swap_mcp_servers``) keeps each stdio MCP server spec on the T3 host and sends the
  node a placeholder entry instead (command ``overwatch-mcp-proxy``, the channel id as its arg,
  no env), so T3's token never crosses the bus.
* The execution node (``node_entry``) turns the placeholder into this module's stub, run with
  its own Python and bus endpoints.
* The stub relays the agent's MCP frames over the bus; the bridge (``LocalMcpServers``) starts
  T3's real command on the T3 host on the first frame and relays its answers back.

Bus topics (channel = ``<tunnel>.<index>``):

    t3mcp.up.<channel>     stub   -> bridge  {"frame"} | {"closed": true}
    t3mcp.down.<channel>   bridge -> stub    {"frame"} | {"closed": true, "reason"}

HTTP/SSE MCP entries are passed through unchanged (the agent reaches their URL directly).
"""
from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import sys
from typing import Any

PLACEHOLDER = "overwatch-mcp-proxy"
TOPIC_MCP_UP = "t3mcp.up."
TOPIC_MCP_DOWN = "t3mcp.down."

log = logging.getLogger("t3_overwatch.mcp_proxy")


def is_stdio(entry: Any) -> bool:
    return (isinstance(entry, dict) and entry.get("type") in (None, "stdio")
            and isinstance(entry.get("command"), str))


def swap_mcp_servers(params: dict[str, Any], tunnel: str,
                     specs: dict[str, dict[str, Any]]) -> dict[str, Any]:
    """Bridge side: keep stdio MCP specs here, send the node placeholders. Adds to ``specs``."""
    servers = params.get("mcpServers")
    if not isinstance(servers, list):
        return params
    out = []
    for entry in servers:
        if is_stdio(entry):
            channel = f"{tunnel}.{len(specs)}"
            specs[channel] = entry
            out.append({"name": entry.get("name", "mcp"), "command": PLACEHOLDER,
                        "args": [channel], "env": []})
        else:
            out.append(entry)
    return {**params, "mcpServers": out}


def node_entry(entry: Any, pub: str, sub: str) -> Any:
    """Node side: turn a placeholder entry into this module's stub."""
    if not (is_stdio(entry) and entry["command"] == PLACEHOLDER and entry.get("args")):
        return entry
    pkg_root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    env = [{"name": "PYTHONPATH",
            "value": os.pathsep.join(p for p in (pkg_root, os.environ.get("PYTHONPATH")) if p)}]
    if os.environ.get("T3_OVERWATCH_MCP_TRACE"):
        env.append({"name": "T3_OVERWATCH_MCP_TRACE", "value": os.environ["T3_OVERWATCH_MCP_TRACE"]})
    return {"type": "stdio", "name": entry.get("name", "mcp"), "command": sys.executable,
            "args": ["-m", "t3_overwatch.mcp_proxy", "--channel", str(entry["args"][0]),
                     "--pub", pub, "--sub", sub],
            "env": env}


def acp_env(entry: dict[str, Any]) -> dict[str, str]:
    env = entry.get("env") or []
    if isinstance(env, dict):
        return {str(k): str(v) for k, v in env.items()}
    return {str(e["name"]): str(e.get("value", "")) for e in env
            if isinstance(e, dict) and "name" in e}


class LocalMcpServers:
    """Bridge side: one T3 MCP command per channel, started on its first frame."""

    def __init__(self, pub: Any, specs: dict[str, dict[str, Any]]) -> None:
        self.pub = pub
        self.specs = specs
        self.procs: dict[str, asyncio.subprocess.Process] = {}
        self.lock = asyncio.Lock()

    async def start(self, channel: str) -> asyncio.subprocess.Process | None:
        async with self.lock:
            if channel in self.procs:
                return self.procs[channel]
            spec = self.specs.get(channel)
            if spec is None:
                return None
            proc = await asyncio.create_subprocess_exec(
                spec["command"], *[str(a) for a in spec.get("args") or []],
                stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
                stderr=sys.stderr, env={**os.environ, **acp_env(spec)},
                limit=16 * 1024 * 1024)
            self.procs[channel] = proc
            asyncio.create_task(self.pump(channel, proc))
            log.info("MCP server %s started for channel %s", spec.get("name"), channel)
            return proc

    async def pump(self, channel: str, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdout
        while line := await proc.stdout.readline():
            try:
                frame = json.loads(line)
            except ValueError:
                continue
            await self.pub.apublish(TOPIC_MCP_DOWN + channel, {"frame": frame})
        code = await proc.wait()
        self.procs.pop(channel, None)
        await self.pub.apublish(TOPIC_MCP_DOWN + channel,
                                {"closed": True, "reason": f"exit {code}"})

    async def on_up(self, msg: Any) -> None:
        channel = msg.topic[len(TOPIC_MCP_UP):]
        data = msg.data
        if data.get("closed"):
            await self.stop(channel)
            return
        if not isinstance(data.get("frame"), dict):
            return
        proc = await self.start(channel)
        if proc is None or proc.stdin is None:
            log.warning("MCP frame for unknown channel %s dropped", channel)
            return
        proc.stdin.write((json.dumps(data["frame"]) + "\n").encode())
        await proc.stdin.drain()

    async def stop(self, channel: str) -> None:
        proc = self.procs.pop(channel, None)
        if proc is not None and proc.returncode is None:
            if proc.stdin:
                proc.stdin.close()
            try:
                await asyncio.wait_for(proc.wait(), 3)
            except TimeoutError:
                proc.terminate()

    async def close(self) -> None:
        for channel in list(self.procs):
            await self.stop(channel)


async def run_stub(channel: str, pub_ep: str, sub_ep: str) -> int:
    """Node side: the stdio MCP server the agent starts; every frame goes over the bus."""
    from overwatch_broker.publisher import Publisher
    from overwatch_broker.subscriber import Subscriber

    pub, sub = Publisher(pub_ep), Subscriber(sub_ep)
    out = sys.stdout.buffer
    done = asyncio.Event()

    async def on_down(msg: Any) -> None:
        if msg.data.get("closed"):
            done.set()
        elif isinstance(msg.data.get("frame"), dict):
            log.debug("down %s", json.dumps(msg.data["frame"])[:400])
            out.write((json.dumps(msg.data["frame"], separators=(",", ":")) + "\n").encode())
            out.flush()

    await pub.aconnect(settle=0.3)
    sub.subscribe(TOPIC_MCP_DOWN + channel, on_down)
    listener = asyncio.create_task(sub.run())
    await sub.wait_ready()

    async def pump_stdin() -> None:
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader(limit=16 * 1024 * 1024)
        await loop.connect_read_pipe(lambda: asyncio.StreamReaderProtocol(reader), sys.stdin)
        while line := await reader.readline():
            try:
                frame = json.loads(line)
            except ValueError:
                continue
            log.debug("up %s", line[:400])
            await pub.apublish(TOPIC_MCP_UP + channel, {"frame": frame})
        await pub.apublish(TOPIC_MCP_UP + channel, {"closed": True})
        done.set()

    stdin = asyncio.create_task(pump_stdin())
    try:
        await done.wait()
    finally:
        for t in (stdin, listener):
            t.cancel()
        await sub.close()
        await pub.aclose()
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="t3-overwatch-mcp-stub", description=__doc__.split("\n")[0])
    p.add_argument("--channel", required=True)
    p.add_argument("--pub", required=True)
    p.add_argument("--sub", required=True)
    a = p.parse_args(argv)
    trace = os.environ.get("T3_OVERWATCH_MCP_TRACE")
    logging.basicConfig(level=logging.DEBUG if trace else logging.INFO,
                        **({"filename": trace} if trace else {"stream": sys.stderr}),
                        format="%(asctime)s t3-mcp-stub %(levelname)s %(message)s")
    try:
        return asyncio.run(run_stub(a.channel, a.pub, a.sub))
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
