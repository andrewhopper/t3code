#!/usr/bin/env python3
# File UUID: 6f1d2b7e-0c4a-4b8e-9a51-2e7d3c9f8a14
"""One command: T3 Code's ACP client runs a turn on an Overwatch execution node, then hits the e-stop.

    overwatch/demo.py            # from the repo root, after `pnpm install` and installing Overwatch

What starts, all on this machine under a throwaway directory:
    ow-broker broker      the shared bus (stands in for the network between T3 and the node)
    overwatchd            the execution node's Overwatch: sessions, tool events, e-stop
    exec_node             runs the ACP agent (the scripted mock unless --agent is given)
    vitest turn           T3's own ACP client (effect-acp) talking to the bridge

Act 1: one turn. The tool call runs on the node, in the node's workspace, and overwatchd records
       the session with source t3code.
Act 2: the e-stop is latched; the same turn's tool call is refused on the node and nothing runs.
Exit code 0 when both acts pass.
"""
from __future__ import annotations

import argparse
import json
import os
import shutil
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path

HERE = Path(__file__).resolve().parent
REPO = HERE.parent
SERVER = REPO / "apps" / "server"
sys.path.insert(0, str(HERE))

from t3_overwatch import node_api as ow  # noqa: E402


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def say(text: str = "") -> None:
    print(text, flush=True)


def wait_for(check, what: str, timeout: float = 30, every: float = 0.3):
    end = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < end:
        try:
            if found := check():
                return found
        except Exception as exc:  # noqa: BLE001 (keep polling until the deadline)
            last = exc
        time.sleep(every)
    raise SystemExit(f"timed out waiting for {what}" + (f": {last}" if last else ""))


def find(name: str, extra: str | None) -> str:
    for d in ([extra] if extra else []) + [str(Path(sys.executable).parent)]:
        if (p := Path(d) / name).exists():
            return str(p)
    if found := shutil.which(name):
        return found
    raise SystemExit(f"{name} not found; install Overwatch (pip install 'overwatch-broker[cli,node]')")


class Demo:
    def __init__(self, a: argparse.Namespace) -> None:
        self.root = Path(tempfile.mkdtemp(prefix="t3-overwatch-demo-"))
        self.logs = self.root / "logs"
        self.logs.mkdir()
        self.ow_home = self.root / "node-a-overwatch"
        self.workspace = self.root / "node-a-workspace"
        self.workspace.mkdir()
        self.procs: list[subprocess.Popen] = []
        self.broker = find("ow-broker", a.overwatch_bin)
        self.overwatchd = find("overwatchd", a.overwatch_bin)
        self.hook = find("ow-broker-hook", a.overwatch_bin)
        self.agent = a.agent
        self.bus_pub = f"tcp://127.0.0.1:{free_port()}"
        self.bus_sub = f"tcp://127.0.0.1:{free_port()}"
        self.env = {
            **os.environ,
            "PYTHONPATH": os.pathsep.join([str(HERE), os.environ.get("PYTHONPATH", "")]),
            "OVERWATCH_BUS_PUB": self.bus_pub,
            "OVERWATCH_BUS_SUB": self.bus_sub,
            "OVERWATCH_HOOK_CMD": self.hook,
        }
        os.environ["OVERWATCH_HOME"] = str(self.ow_home)  # for ow.agentd() in this process

    def start(self, name: str, argv: list[str], **env: str) -> None:
        log = open(self.logs / f"{name}.log", "w")  # noqa: SIM115 (closed when the process ends)
        self.procs.append(subprocess.Popen(argv, env={**self.env, **env}, cwd=self.root,
                                           stdout=log, stderr=subprocess.STDOUT))

    def up(self) -> None:
        self.start("bus", [self.broker, "broker", "--no-fifo",
                           "--pub-endpoint", self.bus_pub, "--sub-endpoint", self.bus_sub])
        self.start("overwatchd", [self.overwatchd, "-v"], OVERWATCH_HOME=str(self.ow_home))
        wait_for(lambda: ow.agentd("status").get("ok"), "overwatchd")
        node = [sys.executable, "-m", "t3_overwatch.exec_node", "--name", "node-a",
                "--workspace", str(self.workspace), "--pub", self.bus_pub, "--sub", self.bus_sub]
        if self.agent:
            node += ["--", *self.agent.split()]
        self.start("exec-node", node, OVERWATCH_HOME=str(self.ow_home))
        wait_for(lambda: "ready node-a" in (self.logs / "exec-node.log").read_text(), "exec node")

    def down(self) -> None:
        for p in reversed(self.procs):
            p.terminate()
        for p in self.procs:
            try:
                p.wait(5)
            except subprocess.TimeoutExpired:
                p.kill()

    def turn(self, n: int) -> dict:
        out = self.root / f"turn-{n}.json"
        env = {
            **self.env,
            "T3_OVERWATCH_BRIDGE_CMD": f"{sys.executable} -m t3_overwatch.bridge",
            "T3_OVERWATCH_NODE": "node-a",
            "T3_OVERWATCH_TURN_OUT": str(out),
        }
        env.pop("OVERWATCH_HOME", None)  # the T3 side has no Overwatch node of its own
        with open(self.logs / f"turn-{n}.log", "w") as log:
            code = subprocess.run(
                ["pnpm", "exec", "vp", "test", "run", "src/provider/overwatch.turn.test.ts"],
                cwd=SERVER, env=env, stdout=log, stderr=subprocess.STDOUT, check=False,
            ).returncode
        if code != 0 or not out.exists():
            raise SystemExit(f"turn {n} failed (exit {code}); see {self.logs / f'turn-{n}.log'}")
        return json.loads(out.read_text())

    def session(self, sid: str) -> dict:
        def seen():
            for s in ow.agentd("sessions").get("sessions", []):
                if s.get("session") == sid and s.get("events", 0) >= 5:
                    return s
            return None
        return wait_for(seen, f"Overwatch session {sid}", 20)

    def events(self, sid: str) -> list[dict]:
        out = []
        for f in (self.ow_home / "events").glob("*.jsonl"):
            for line in f.read_text().splitlines():
                ev = json.loads(line)
                if ev.get("session_id") == sid:
                    out.append(ev)
        return out


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    p.add_argument("--overwatch-bin", help="directory holding overwatchd, ow-broker, ow-broker-hook")
    p.add_argument("--agent", help="ACP agent command for the node (default: the scripted mock)")
    p.add_argument("--keep", action="store_true", help="keep the throwaway directory")
    a = p.parse_args()
    d = Demo(a)
    ok = True
    try:
        say(f"Starting the bus, overwatchd and execution node-a under {d.root}")
        d.up()

        say("\nAct 1: T3's ACP client runs one turn through the bridge")
        t1 = d.turn(1)
        s1 = d.session(t1["sessionId"])
        ev1 = d.events(t1["sessionId"])
        ran = t1["toolStatuses"] == ["completed"] and str(d.workspace) in t1["text"]
        src = {e.get("ocp_source") for e in ev1} == {"t3code"}
        say(f"  agent said: {t1['text'].strip()!r}")
        say(f"  tool call: {t1['toolStatuses']}  ran in node workspace: {ran}")
        say(f"  Overwatch session {s1['session']}: events={s1.get('events')} source t3code: {src}")
        ok &= ran and src

        say("\nAct 2: latch node-a's e-stop, run the same turn")
        latch = ow.agentd("estop", reason="demo: operator pulled the brake")["estop"]
        try:
            t2 = d.turn(2)
        finally:
            ow.agentd("estop.clear", estopId=latch["estopId"])
        denied = wait_for(lambda: [e for e in d.events(t2["sessionId"])
                                   if e.get("ocp_verdict") == "deny"], "the denial in Overwatch", 20)
        blocked = t2["toolStatuses"] == ["failed"] and "[Overwatch]" in t2["text"]
        say(f"  tool call: {t2['toolStatuses']}  Overwatch denials recorded: {len(denied)}")
        say(f"  agent said: {t2['text'].strip()!r}")
        ok &= blocked and len(denied) == 1

        say("\nPASS" if ok else "\nFAIL")
        return 0 if ok else 1
    finally:
        d.down()
        if not a.keep and ok:
            shutil.rmtree(d.root, ignore_errors=True)
        else:
            say(f"logs kept in {d.logs}")


if __name__ == "__main__":
    raise SystemExit(main())
