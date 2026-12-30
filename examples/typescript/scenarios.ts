import { pathToFileURL } from "node:url";

import { Harness } from "../../sdks/typescript/src/index.ts";

import * as lostUpdate from "./01_lost_update.ts";
import * as writeSkew from "./02_write_skew.ts";
import * as ambiguousCommit from "./03_ambiguous_commit.ts";
import * as timeoutRecovery from "./04_timeout_recovery.ts";
import * as failoverReadonly from "./05_failover_readonly.ts";
import { loadPg } from "./pg_helper.ts";
import type { PgModuleLike } from "./pg_helper.ts";

export const SCENARIOS = [
  "01-lost-update",
  "02-write-skew",
  "03-ambiguous-commit",
  "04-timeout-recovery",
  "05-failover-readonly",
] as const;

export type ScenarioName = (typeof SCENARIOS)[number];

export const MODES = ["buggy", "fixed"] as const;

export type ScenarioMode = (typeof MODES)[number];

export interface ParsedCliArgs {
  readonly scenario: ScenarioName;
  readonly mode: ScenarioMode;
}

interface ScenarioModule {
  readonly RESET_SQL: string;
  buggy(harness: Harness, pg: PgModuleLike): Promise<void>;
  fixed(harness: Harness, pg: PgModuleLike): Promise<void>;
}

const REGISTRY: Readonly<Record<ScenarioName, ScenarioModule>> = {
  "01-lost-update": lostUpdate,
  "02-write-skew": writeSkew,
  "03-ambiguous-commit": ambiguousCommit,
  "04-timeout-recovery": timeoutRecovery,
  "05-failover-readonly": failoverReadonly,
};

export function isScenarioName(raw: string): raw is ScenarioName {
  return (SCENARIOS as ReadonlyArray<string>).includes(raw);
}

export function isScenarioMode(raw: string): raw is ScenarioMode {
  return (MODES as ReadonlyArray<string>).includes(raw);
}

export function resetSqlForScenario(scenario: ScenarioName): string {
  return REGISTRY[scenario].RESET_SQL;
}

export function parseCliArgs(argv: ReadonlyArray<string>): ParsedCliArgs {
  let scenario: string | undefined;
  let mode: string | undefined;

  for (let i = 0; i < argv.length; i += 1) {
    const token = argv[i];
    if (token === "--scenario") {
      scenario = argv[++i];
    } else if (token.startsWith("--scenario=")) {
      scenario = token.slice("--scenario=".length);
    } else if (token === "--mode") {
      mode = argv[++i];
    } else if (token.startsWith("--mode=")) {
      mode = token.slice("--mode=".length);
    } else {
      throw new Error(`unexpected argument: ${token}`);
    }
  }

  if (scenario === undefined || !isScenarioName(scenario)) {
    throw new Error(
      `invalid or missing --scenario ${JSON.stringify(scenario)}; expected one of ${SCENARIOS.join(", ")}`,
    );
  }
  if (mode === undefined || !isScenarioMode(mode)) {
    throw new Error(
      `invalid or missing --mode ${JSON.stringify(mode)}; expected one of ${MODES.join(", ")}`,
    );
  }

  return { scenario, mode };
}

export async function runScenario(scenario: ScenarioName, mode: ScenarioMode): Promise<void> {
  const pg = await loadPg();
  const harness = await Harness.fromEnv();
  try {
    const mod = REGISTRY[scenario];
    if (mode === "buggy") {
      await mod.buggy(harness, pg);
    } else {
      await mod.fixed(harness, pg);
    }
  } finally {
    harness.close();
  }
}

async function main(): Promise<void> {
  const parsed = parseCliArgs(process.argv.slice(2));
  await runScenario(parsed.scenario, parsed.mode);
}

const isEntrypoint =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isEntrypoint) {
  main().catch((err) => {
    const code =
      typeof err === "object" &&
      err !== null &&
      "code" in err &&
      typeof (err as { code?: unknown }).code === "string"
        ? (err as { code: string }).code
        : undefined;
    const message = err instanceof Error ? err.message : String(err);
    const detail = code !== undefined ? `sqlstate=${code}: ${message}` : message;
    process.stderr.write(`${detail}\n`);
    process.exitCode = 1;
  });
}
