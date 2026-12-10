// File UUID: 3571aec0-a068-4c74-ae93-5bf8dfe2cb75
/**
 * One ACP turn through the Overwatch bridge, using T3's own ACP client (effect-acp).
 *
 * Skipped unless `T3_OVERWATCH_BRIDGE_CMD` is set; `overwatch/demo.py` sets it, starts the bus,
 * overwatchd and an execution node, and reads the JSON this writes to `T3_OVERWATCH_TURN_OUT`.
 */
import * as NodeFS from "node:fs";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { it } from "@effect/vitest";
import * as AcpClient from "effect-acp/client";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Layer from "effect/Layer";
import { ChildProcess, ChildProcessSpawner } from "effect/process";
import * as Ref from "effect/Ref";
import * as Scope from "effect/Scope";
import { expect } from "vite-plus/test";

import { readOverwatchConfig } from "./overwatch.ts";

const config = readOverwatchConfig(process.env);

interface UpdateLike {
  readonly update?: {
    readonly sessionUpdate?: string;
    readonly status?: string;
    readonly content?: { readonly text?: string };
  };
}

it.layer(NodeServices.layer)("Overwatch bridge turn", (it) => {
  it.effect.skipIf(config === undefined)("runs a prompt on an execution node", () =>
    Effect.gen(function* () {
      const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
      const handle = yield* spawner.spawn(
        ChildProcess.make(config!.commandPath, [...config!.commandArgs], { env: process.env }),
      );
      const scope = yield* Scope.make();
      const context = yield* Layer.buildWithScope(AcpClient.layerChildProcess(handle), scope);
      const updates = yield* Ref.make<Array<UpdateLike>>([]);

      const result = yield* Effect.gen(function* () {
        const acp = yield* AcpClient.AcpClient;
        // The person approves every tool call; Overwatch can still refuse it on the node.
        yield* acp.handleRequestPermission(() =>
          Effect.succeed({ outcome: { outcome: "selected", optionId: "allow" } } as const),
        );
        yield* acp.handleSessionUpdate((notification) =>
          Ref.update(updates, (all) => [...all, notification as UpdateLike]),
        );
        yield* acp.agent.initialize({
          protocolVersion: 1,
          clientCapabilities: { fs: { readTextFile: false, writeTextFile: false } },
          clientInfo: { name: "t3code", version: "0.0.0" },
        });
        const session = yield* acp.agent.createSession({ cwd: process.cwd(), mcpServers: [] });
        const prompt = yield* acp.agent.prompt({
          sessionId: session.sessionId,
          prompt: [{ type: "text", text: process.env.T3_OVERWATCH_PROMPT ?? "Where are you?" }],
        });
        const seen = yield* Ref.get(updates);
        return {
          sessionId: session.sessionId,
          stopReason: prompt.stopReason,
          text: seen
            .filter((u) => u.update?.sessionUpdate === "agent_message_chunk")
            .map((u) => u.update?.content?.text ?? "")
            .join(""),
          toolStatuses: seen
            .filter((u) => u.update?.sessionUpdate === "tool_call_update")
            .map((u) => u.update?.status)
            .filter((s) => s === "completed" || s === "failed"),
        };
      }).pipe(Effect.provide(context), Effect.ensuring(Scope.close(scope, Exit.void)));

      expect(result.stopReason).toBe("end_turn");
      const out = process.env.T3_OVERWATCH_TURN_OUT;
      if (out) NodeFS.writeFileSync(out, JSON.stringify(result));
    }),
  );
});
