// File UUID: 9c908723-df99-4571-8f75-099254db2746
import { ProviderDriverKind } from "@t3tools/contracts";
import * as NodeServices from "@effect/platform-node/NodeServices";
import * as HostProcess from "@t3tools/shared/HostProcess";
import { it as effectIt } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import { describe, expect, it } from "vite-plus/test";

import { ServerSettingsService } from "../serverSettings.ts";
import {
  OVERWATCH_INSTANCE_ID,
  OVERWATCH_ONLY_REASON,
  overwatchBlockedReason,
  readOverwatchConfig,
  seedOverwatchInstance,
} from "./overwatch.ts";

describe("readOverwatchConfig", () => {
  it("is off without a bridge command", () => {
    expect(readOverwatchConfig({})).toBeUndefined();
    expect(readOverwatchConfig({ T3_OVERWATCH_BRIDGE_CMD: "  " })).toBeUndefined();
  });

  it("splits the bridge command and reads the only flag", () => {
    expect(
      readOverwatchConfig({
        T3_OVERWATCH_BRIDGE_CMD: "/usr/bin/python3 -m t3_overwatch.bridge",
        T3_OVERWATCH_ONLY: "1",
      }),
    ).toEqual({
      commandPath: "/usr/bin/python3",
      commandArgs: ["-m", "t3_overwatch.bridge"],
      only: true,
    });
  });
});

describe("overwatchBlockedReason", () => {
  const config = { commandPath: "python3", commandArgs: [], only: true };

  it("turns off every driver but the ACP one when Overwatch-only is on", () => {
    expect(overwatchBlockedReason(config, ProviderDriverKind.make("codex"))).toBe(
      OVERWATCH_ONLY_REASON,
    );
    expect(overwatchBlockedReason(config, ProviderDriverKind.make("acpRegistry"))).toBeUndefined();
  });

  it("blocks nothing otherwise", () => {
    const codex = ProviderDriverKind.make("codex");
    expect(overwatchBlockedReason(undefined, codex)).toBeUndefined();
    expect(overwatchBlockedReason({ ...config, only: false }, codex)).toBeUndefined();
  });
});

describe("seedOverwatchInstance", () => {
  const seed = (env: NodeJS.ProcessEnv) =>
    Effect.gen(function* () {
      yield* seedOverwatchInstance().pipe(Effect.provideService(HostProcess.Environment, env));
      const settings = yield* ServerSettingsService;
      return (yield* settings.getSettings).providerInstances[OVERWATCH_INSTANCE_ID];
    }).pipe(
      Effect.provide(
        Layer.mergeAll(
          ServerSettingsService.layerTest({
            providerInstances: {
              [OVERWATCH_INSTANCE_ID]: {
                driver: ProviderDriverKind.make("acpRegistry"),
                displayName: "My Overwatch",
                config: { source: "local", commandPath: "/old/python" },
              },
            },
          }),
        ).pipe(Layer.provideMerge(NodeServices.layer)),
      ),
    );

  effectIt.effect("leaves settings alone when Overwatch is not configured", () =>
    seed({}).pipe(
      Effect.map((instance) =>
        expect(instance?.config).toEqual({ source: "local", commandPath: "/old/python" }),
      ),
    ),
  );

  effectIt.effect("points the instance at the bridge and keeps user edits", () =>
    seed({ T3_OVERWATCH_BRIDGE_CMD: "/opt/ow/bin/python -m t3_overwatch.bridge" }).pipe(
      Effect.map((instance) => {
        expect(instance?.displayName).toBe("My Overwatch");
        expect(instance?.driver).toBe("acpRegistry");
        expect(instance?.config).toEqual({
          source: "local",
          commandPath: "/opt/ow/bin/python",
          commandArgs: ["-m", "t3_overwatch.bridge"],
        });
      }),
    ),
  );
});
