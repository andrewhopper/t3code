# File UUID: 4b7c0e2a-91d3-4f5e-8a6b-c3d2e1f0a9b8
"""The execution node's relay rules, without a bus or overwatchd (stdlib unittest)."""
from __future__ import annotations

import asyncio
import json
import sys
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from t3_overwatch import exec_node  # noqa: E402


class FakeHooks:
    def __init__(self) -> None:
        self.events: list[tuple[str, dict]] = []

    def emit(self, event: str, session_id: str, cwd: str, **extra) -> None:
        self.events.append((event, {"session_id": session_id, "cwd": cwd, **extra}))


class FakePub:
    def __init__(self) -> None:
        self.sent: list[tuple[str, dict]] = []

    async def apublish(self, topic: str, data: dict) -> None:
        self.sent.append((topic, data))


class FakeStdin:
    def __init__(self) -> None:
        self.lines: list[dict] = []

    def write(self, data: bytes) -> None:
        self.lines.append(json.loads(data))

    async def drain(self) -> None:
        return None


def tunnel() -> exec_node.Tunnel:
    node = SimpleNamespace(name="node-a", workspace=Path("/srv/ws"), hooks=FakeHooks(),
                           pub=FakePub(), tunnels={})
    proc = SimpleNamespace(stdin=FakeStdin(), stdout=None, returncode=None)
    return exec_node.Tunnel(node, "t1", proc)  # type: ignore[arg-type]


PERMISSION = {"jsonrpc": "2.0", "id": "agent-3", "method": "session/request_permission",
              "params": {"sessionId": "s1",
                         "toolCall": {"toolCallId": "tool-2", "title": "Run ls"},
                         "options": [{"optionId": "allow", "kind": "allow_once"},
                                     {"optionId": "reject", "kind": "reject_once"}]}}


class TunnelTest(unittest.TestCase):
    def test_session_new_runs_in_the_node_workspace(self) -> None:
        t = tunnel()
        asyncio.run(t.down({"jsonrpc": "2.0", "id": 2, "method": "session/new",
                            "params": {"cwd": "/Users/a/code", "mcpServers": []}}))
        sent = t.proc.stdin.lines[0]["params"]
        self.assertEqual(sent["cwd"], "/srv/ws")
        self.assertEqual(sent["_meta"]["t3/cwd"], "/Users/a/code")

    def test_allowed_permission_goes_to_t3(self) -> None:
        t = tunnel()
        with mock.patch.object(exec_node, "estop_block_message", return_value=None):
            forward = asyncio.run(t.observe(PERMISSION))
        self.assertTrue(forward)
        self.assertEqual(t.proc.stdin.lines, [])
        self.assertEqual(t.node.hooks.events[0][1]["ocp_verdict"], "allow")

    def test_estop_rejects_on_the_node_and_reports_one_denial(self) -> None:
        t = tunnel()
        with mock.patch.object(exec_node, "estop_block_message", return_value="e-stop latched"):
            asyncio.run(t.observe({"jsonrpc": "2.0", "method": "session/update", "params": {
                "sessionId": "s1", "update": {"sessionUpdate": "tool_call",
                                              "toolCallId": "tool-2", "title": "Run ls"}}}))
            forward = asyncio.run(t.observe(PERMISSION))
        self.assertFalse(forward)
        answer = t.proc.stdin.lines[0]
        self.assertEqual(answer["id"], "agent-3")
        self.assertEqual(answer["result"]["outcome"], {"outcome": "selected", "optionId": "reject"})
        verdicts = [e[1]["ocp_verdict"] for e in t.node.hooks.events if e[0] == "PreToolUse"]
        self.assertEqual(verdicts, ["deny"])
        topic, data = t.node.pub.sent[-1]
        self.assertEqual(topic, "t3acp.up.t1")
        self.assertIn("[Overwatch] e-stop latched", data["frame"]["params"]["update"]["content"]["text"])

    def test_estop_latched_after_announce_still_blocks(self) -> None:
        t = tunnel()
        with mock.patch.object(exec_node, "estop_block_message", side_effect=[None, "latched"]):
            asyncio.run(t.gate("s1", {"toolCallId": "tool-2"}))
            blocked = asyncio.run(t.gate("s1", {"toolCallId": "tool-2"}))
        self.assertEqual(blocked, "latched")
        verdicts = [e[1]["ocp_verdict"] for e in t.node.hooks.events]
        self.assertEqual(verdicts, ["allow", "deny"])


if __name__ == "__main__":
    unittest.main()
