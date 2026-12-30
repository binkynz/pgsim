import assert from "node:assert/strict";
import { spawnSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import {
  MODES,
  SCENARIOS,
  parseCliArgs,
  resetSqlForScenario,
  validateSchemaName,
} from "./scenarios.ts";
import type { ScenarioMode, ScenarioName } from "./scenarios.ts";

const EXPECTED_SCENARIOS = [
  "01-lost-update",
  "02-write-skew",
  "03-ambiguous-commit",
  "04-timeout-recovery",
  "05-failover-readonly",
] as const;

const __dirname = path.dirname(fileURLToPath(import.meta.url));
const SCENARIOS_SCRIPT = path.join(__dirname, "scenarios.ts");

function pgsimArgs(
  upstream: string,
  scenario: ScenarioName,
  mode: ScenarioMode,
  resetSql: string,
): string[] {
  const harnessCmd = [
    process.execPath,
    "--experimental-strip-types",
    SCENARIOS_SCRIPT,
    "--scenario",
    scenario,
    "--mode",
    mode,
  ];
  if (scenario === "01-lost-update" || scenario === "02-write-skew") {
    return [
      "explore",
      "--upstream",
      upstream,
      "--reset-sql",
      resetSql,
      "--max-choice-runs",
      "1",
      "--max-dpor-runs",
      "16",
      "--json",
      "--",
      ...harnessCmd,
    ];
  }

  const faultKind =
    scenario === "03-ambiguous-commit"
      ? "ambiguous_commit"
      : scenario === "04-timeout-recovery"
        ? "statement_timeout"
        : "read_only_transaction";
  const args = ["sweep", "--upstream", upstream, "--fault-kind", faultKind];
  if (scenario === "03-ambiguous-commit") {
    args.push("--site-kind", "commit_boundary");
  }
  args.push("--reset-sql", resetSql, "--json", "--", ...harnessCmd);
  return args;
}

test("scenario registry contains all five canonical bugs", () => {
  assert.deepEqual(SCENARIOS, EXPECTED_SCENARIOS);
  assert.deepEqual(MODES, ["buggy", "fixed"]);
});

test("parseCliArgs accepts every valid scenario and mode combination", () => {
  for (const scenario of EXPECTED_SCENARIOS) {
    for (const mode of MODES) {
      assert.deepEqual(parseCliArgs(["--scenario", scenario, "--mode", mode]), {
        scenario,
        mode,
      });
      assert.deepEqual(parseCliArgs([`--scenario=${scenario}`, `--mode=${mode}`]), {
        scenario,
        mode,
      });
    }
  }
});

test("parseCliArgs rejects invalid scenario, mode, and unknown flags", () => {
  assert.throws(() => parseCliArgs(["--scenario", "99-unknown", "--mode", "buggy"]));
  assert.throws(() => parseCliArgs(["--scenario", "01-lost-update", "--mode", "broken"]));
  assert.throws(() => parseCliArgs(["--scenario", "01-lost-update"]));
  assert.throws(() => parseCliArgs(["--mode", "fixed"]));
  assert.throws(() => parseCliArgs(["--scenario", "01-lost-update", "--mode", "fixed", "--bogus"]));
});

test("resetSqlForScenario and validateSchemaName work offline", () => {
  for (const scenario of EXPECTED_SCENARIOS) {
    const plain = resetSqlForScenario(scenario);
    assert.match(plain, /CREATE TABLE IF NOT EXISTS/);
    assert.match(plain, /TRUNCATE TABLE/);

    const scoped = resetSqlForScenario(scenario, "ex_test");
    assert.match(scoped, /ex_test\./);
  }
  assert.throws(() => validateSchemaName("bad; DROP TABLE users"));
});

test("live conformance: all five scenarios fail buggy and pass fixed", async (t) => {
  const pgsimBin = process.env.PGSIM_BIN;
  const dbUrl = process.env.PGSIM_TEST_DATABASE_URL;
  if (!pgsimBin || !dbUrl) {
    t.skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live tests");
    return;
  }

  let pg: { Client: new (cfg: { connectionString: string }) => { connect(): Promise<void>; query(sql: string): Promise<unknown>; end(): Promise<void> } };
  try {
    const mod = (await import("pg")) as Record<string, unknown>;
    pg = ((mod.default as Record<string, unknown> | undefined) ?? mod) as typeof pg;
  } catch {
    t.skip("pg driver is not installed");
    return;
  }

  for (const scenario of EXPECTED_SCENARIOS) {
    for (const mode of MODES) {
      const schema = `pgsim_ts_${randomBytes(6).toString("hex")}`;
      const resetSql = resetSqlForScenario(scenario, schema);
      const admin = new pg.Client({ connectionString: dbUrl });
      await admin.connect();
      await admin.query(`CREATE SCHEMA ${schema}`);
      try {
        const result = spawnSync(pgsimBin, pgsimArgs(dbUrl, scenario, mode, resetSql), {
          env: { ...process.env, PGSIM_EXAMPLE_SCHEMA: schema },
          encoding: "utf8",
          timeout: 120_000,
        });
        assert.equal(result.error, undefined, `spawn error for ${scenario}/${mode}`);
        const payload = JSON.parse(result.stdout) as { outcome?: string };
        if (mode === "buggy") {
          assert.notEqual(result.status, 0, `${scenario}/buggy should fail: ${result.stdout}`);
          assert.equal(payload.outcome, "failure_found", `${scenario}/buggy outcome`);
        } else {
          assert.equal(result.status, 0, `${scenario}/fixed should pass: ${result.stdout}`);
          assert.equal(payload.outcome, "all_passed", `${scenario}/fixed outcome`);
        }
      } finally {
        await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
        await admin.end();
      }
    }
  }
});
