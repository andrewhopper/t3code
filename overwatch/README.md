# T3 Code on Overwatch (Phase 1)

![T3 Code on Overwatch, planned architecture v1](../docs/architecture/t3code-on-overwatch.png)

T3 Code normally starts every agent as a child process of its server and talks to it over stdio.
With this change it can instead hand the agent to an **Overwatch execution node**: T3 starts a
small bridge, the bridge carries T3's ACP frames over the Overwatch bus, and the node runs the
real agent under its own `overwatchd` (sessions, tool events, e-stop).

| Seam                   | T3 today                                  | Phase 1                                     | Later                                  |
| ---------------------- | ----------------------------------------- | ------------------------------------------- | -------------------------------------- |
| 2.1 Process management | child process + stdio                     | **node runs the agent; bus carries ACP**    |                                        |
| 2.2 Database           | `statev2.sqlite`                          | unchanged                                   | Phase 2: Overwatch control store       |
| 2.3 File store         | files under the state dir, local checkout | unchanged (agent uses the node's workspace) | Phase 3: needs an Overwatch blob store |
| 2.4 FE to BE           | WebSocket                                 | unchanged                                   | Phase 2: owgateway                     |

The topic contract below is this fork's own and is **provisional**: identity, files and IPC
(MCP included) move to Overwatch's canonical spec once it is published.

## Run the demo

```bash
pip install 'overwatch-broker[cli,node]'   # overwatchd, ow-broker, ow-broker-hook
pnpm install
python overwatch/demo.py
```

It starts the bus, `overwatchd` and an execution node in a throwaway directory, then runs two
turns with T3's own ACP client (`apps/server/src/provider/overwatch.turn.test.ts`):

1. The tool call runs on the node, in the node's workspace, and Overwatch records the session
   with source `t3code`.
2. With the node's e-stop latched, the same tool call is refused on the node and nothing runs.

Exit code 0 means both passed. `--agent "<cmd>"` runs a real ACP agent on the node instead of
the scripted mock.

## Use it with a T3 server

On the T3 host:

```bash
export T3_OVERWATCH_BRIDGE_CMD="python3 -m t3_overwatch.bridge"   # with overwatch/ on PYTHONPATH
export OVERWATCH_BUS_PUB=tcp://bus-host:5556 OVERWATCH_BUS_SUB=tcp://bus-host:5555
export T3_OVERWATCH_NODE=node-a      # optional; default: any node
export T3_OVERWATCH_ONLY=1           # optional; turns every other provider off on this host
```

The server then lists an ACP provider named **Overwatch** whose command is the bridge.

On each execution node (with `overwatchd` running):

```bash
python -m t3_overwatch.exec_node --name node-a --workspace /srv/t3 \
  --pub tcp://bus-host:5556 --sub tcp://bus-host:5555 -- claude-code-acp
```

## Bus topics

| Topic                  | From   | Data                                                    |
| ---------------------- | ------ | ------------------------------------------------------- |
| `t3acp.open`           | bridge | `{tunnel, node, client}`; repeated until answered       |
| `t3acp.down.<tunnel>`  | bridge | `{frame}`: one JSON-RPC frame from T3                   |
| `t3acp.up.<tunnel>`    | node   | `{frame}`, `{opened, node, host}` or `{closed, reason}` |
| `t3acp.close.<tunnel>` | bridge | `{}` when T3 closes stdin                               |

## What the node does to the frames

- `session/new`: `cwd` becomes the node's workspace; T3's path is kept in `_meta["t3/cwd"]`.
- Reports to `overwatchd`: SessionStart, UserPromptSubmit, PreToolUse (one verdict per tool
  call), PostToolUse, Stop, all with `OVERWATCH_SOURCE=t3code`.
- `session/request_permission` while the e-stop is latched: the node answers the agent with its
  reject option and tells T3 why; T3 never sees the request.

## Known gaps

- Tool calls an agent runs without asking permission are reported but cannot be stopped.
- MCP servers T3 passes in `session/new` point at a command and a localhost endpoint on the T3
  host, so a remote agent cannot reach them yet.
- Database, file store and the WebSocket are unchanged (Phases 2 and 3).
- Tested on one machine with TCP on localhost; not yet across hosts.

## Tests

```bash
python -m unittest discover -s overwatch/tests
cd apps/server && pnpm exec vp test run src/provider/overwatch.test.ts
```

## Two-box setup (`deploy/`)

Scripts that rebuild the proof setup: an execution node (box A) and a T3 server (box B), joined over Tailscale.
Run each as root from a checkout of this branch. Secrets come from SSM and are never echoed.

```bash
# box A: bus, overwatchd, Claude via ACP, control API, console, bus tap
OVERWATCH_WHEEL_URL=... VIEWER_TGZ_URL=... overwatch/deploy/node.sh
# box B: T3 server, relaying its agent to box A
OVERWATCH_WHEEL_URL=... NODE_IP=<box A tailnet IP> overwatch/deploy/t3.sh
```

| Box | Port   | What                                                                                      |
| --- | ------ | ----------------------------------------------------------------------------------------- |
| A   | 7701/2 | Overwatch bus (pub/sub)                                                                   |
| A   | 3456   | Console; control API at `/ctl/api/v1`, token in `~ubuntu/.config/overwatch/console-token` |
| A   | 7711   | Live raw bus traffic                                                                      |
| B   | 3773   | T3 Code (`node src/bin.ts pair` for a sign-in link)                                       |
