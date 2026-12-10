# File UUID: d3a826f8-2c4f-4fde-9a80-c0c2f32df98c
"""T3 Code on Overwatch: T3's agent processes run on an Overwatch node, reached over the bus.

    T3 server --ACP stdio--> bridge.py --Overwatch bus--> exec_node.py --ACP stdio--> agent

* ``bridge.py`` is the ACP agent T3 spawns (an ``acpRegistry`` instance with a local command).
  It runs no model. It tunnels every ACP frame over the Overwatch bus.
* ``exec_node.py`` runs on the execution host, next to that host's ``overwatchd``. It starts the
  real ACP agent there, reports the session to Overwatch (``OVERWATCH_SOURCE=t3code``) and holds
  tool permission requests while the node's e-stop is latched.
* ``mock_agent.py`` is a scripted ACP agent for runs without a model key.

Bus topics (OCP pub/sub, JSON envelopes from ``overwatch_broker.message.Message``):

    t3acp.open            bridge -> nodes   {"tunnel", "node", "client"}
    t3acp.down.<tunnel>   bridge -> node    {"frame"}            one JSON-RPC frame from T3
    t3acp.up.<tunnel>     node   -> bridge  {"frame"} | {"opened", "node"} | {"closed", "reason"}
    t3acp.close.<tunnel>  bridge -> node    {}                   T3 closed the agent's stdin
"""

TOPIC_OPEN = "t3acp.open"
TOPIC_DOWN = "t3acp.down."
TOPIC_UP = "t3acp.up."
TOPIC_CLOSE = "t3acp.close."
SOURCE = "t3code"
