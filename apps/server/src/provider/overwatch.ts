// File UUID: 9ce5f4ef-ad75-4cfe-bdd9-65a52bf8f458
/**
 * `T3_OVERWATCH_BRIDGE_CMD` adds an "Overwatch" ACP agent whose command relays T3's ACP frames over
 * the Overwatch bus to an execution node (see overwatch/README.md). `T3_OVERWATCH_ONLY=1` turns
 * every other driver off on this host.
 */
import {
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderInstanceConfig,
} from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Effect from "effect/Effect";

import * as Settings from "../serverSettings.ts";

export const OVERWATCH_INSTANCE_ID = ProviderInstanceId.make("overwatch");
const OVERWATCH_DRIVER = ProviderDriverKind.make("acpRegistry");

/** Shown on every other provider while `T3_OVERWATCH_ONLY` is on. Copy: see overwatch/copy.yml. */
export const OVERWATCH_ONLY_REASON =
  "This server runs agents only through Overwatch, so this provider is turned off here.";

export interface OverwatchConfig {
  readonly commandPath: string;
  readonly commandArgs: ReadonlyArray<string>;
  readonly only: boolean;
}

const truthy = (value: string | undefined) =>
  value !== undefined && ["1", "true", "yes", "on"].includes(value.trim().toLowerCase());

/** The Overwatch settings in an environment, or undefined when Overwatch is not configured. */
export const readOverwatchConfig = (env: NodeJS.ProcessEnv): OverwatchConfig | undefined => {
  const parts = (env.T3_OVERWATCH_BRIDGE_CMD ?? "").trim().split(/\s+/).filter(Boolean);
  const [commandPath, ...commandArgs] = parts;
  if (commandPath === undefined) return undefined;
  return { commandPath, commandArgs, only: truthy(env.T3_OVERWATCH_ONLY) };
};

/** Why a driver is unavailable under Overwatch-only, or undefined when it may run. */
export const overwatchBlockedReason = (
  config: OverwatchConfig | undefined,
  driver: ProviderDriverKind,
): string | undefined =>
  config?.only === true && driver !== OVERWATCH_DRIVER ? OVERWATCH_ONLY_REASON : undefined;

/** Adds or refreshes the "Overwatch" ACP agent; keeps user edits such as the display name. */
export const seedOverwatchInstance = Effect.fn("Overwatch.seedOverwatchInstance")(function* () {
  const config = readOverwatchConfig(yield* HostProcess.Environment);
  if (config === undefined) return;
  const serverSettings = yield* Settings.ServerSettingsService;
  const existing = (yield* serverSettings.getSettings).providerInstances[OVERWATCH_INSTANCE_ID];
  const existingConfig = existing?.config as Record<string, unknown> | undefined;
  const sameArgs =
    JSON.stringify(existingConfig?.commandArgs ?? null) === JSON.stringify(config.commandArgs);
  if (existingConfig?.commandPath === config.commandPath && sameArgs) return;
  const instance: ProviderInstanceConfig = {
    displayName: "Overwatch",
    ...existing,
    driver: OVERWATCH_DRIVER,
    config: {
      ...existingConfig,
      source: "local",
      commandPath: config.commandPath,
      commandArgs: [...config.commandArgs],
    },
  };
  yield* serverSettings.updateProviderInstance({
    operation: "upsert",
    instanceId: OVERWATCH_INSTANCE_ID,
    instance,
  });
});
