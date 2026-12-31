import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { randomBytes } from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";
import { promisify } from "node:util";

import { ProxySidecar, explore, replay, shrink, sweep } from "../../sdks/typescript/src/index.ts";
import type { ExploreResult, SweepResult } from "../../sdks/typescript/src/index.ts";

import { MODES, SCENARIOS, parseCliArgs, resetSqlForScenario } from "./scenarios.ts";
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

function withSearchPath(dbUrl: string, schema: string): string {
  const hashIdx = dbUrl.indexOf("#");
  const base = hashIdx === -1 ? dbUrl : dbUrl.slice(0, hashIdx);
  const fragment = hashIdx === -1 ? "" : dbUrl.slice(hashIdx);
  const qIdx = base.indexOf("?");
  if (qIdx === -1) {
    return `${base}?options=-csearch_path=${schema}${fragment}`;
  }
  const prefix = base.slice(0, qIdx);
  const parts = base.slice(qIdx + 1).split("&").filter((part) => part.length > 0);
  let merged = false;
  const updated = parts.map((part) => {
    if (part.startsWith("options=")) {
      merged = true;
      const existing = part.slice("options=".length);
      return `options=${existing}%20-csearch_path=${schema}`;
    }
    return part;
  });
  if (!merged) {
    updated.push(`options=-csearch_path=${schema}`);
  }
  return `${prefix}?${updated.join("&")}${fragment}`;
}

function harnessCommand(scenario: ScenarioName, mode: ScenarioMode): string[] {
  return [
    process.execPath,
    "--experimental-strip-types",
    SCENARIOS_SCRIPT,
    "--scenario",
    scenario,
    "--mode",
    mode,
  ];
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

test("resetSqlForScenario uses clean unqualified table names", () => {
  for (const scenario of EXPECTED_SCENARIOS) {
    const sql = resetSqlForScenario(scenario);
    assert.match(sql, /CREATE TABLE IF NOT EXISTS [a-z_]+ \(/);
    assert.match(sql, /TRUNCATE TABLE [a-z_]+/);
  }
});

test("withSearchPath merges options and preserves query and fragment", () => {
  assert.equal(
    withSearchPath("postgres://u:p@127.0.0.1:5432/db", "s1"),
    "postgres://u:p@127.0.0.1:5432/db?options=-csearch_path=s1",
  );
  assert.equal(
    withSearchPath("postgres://u:p@127.0.0.1:5432/db?sslmode=disable#frag", "s1"),
    "postgres://u:p@127.0.0.1:5432/db?sslmode=disable&options=-csearch_path=s1#frag",
  );
  assert.equal(
    withSearchPath("postgres://u:p@127.0.0.1:5432/db?options=-cwork_mem=4MB&sslmode=disable#frag", "s1"),
    "postgres://u:p@127.0.0.1:5432/db?options=-cwork_mem=4MB%20-csearch_path=s1&sslmode=disable#frag",
  );
});

test("live conformance: all five scenarios fail buggy and pass fixed", async (t) => {
  const pgsimBin = process.env.PGSIM_BIN;
  const dbUrl = process.env.PGSIM_TEST_DATABASE_URL;
  if (!pgsimBin || !dbUrl) {
    t.skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live tests");
    return;
  }

  let pg: {
    Client: new (cfg: { connectionString: string }) => {
      connect(): Promise<void>;
      query(sql: string): Promise<unknown>;
      end(): Promise<void>;
    };
  };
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
      const scopedUpstream = withSearchPath(dbUrl, schema);
      const resetSql = resetSqlForScenario(scenario);
      const admin = new pg.Client({ connectionString: dbUrl });
      await admin.connect();
      await admin.query(`CREATE SCHEMA ${schema}`);
      try {
        const cmd = harnessCommand(scenario, mode);
        const result: ExploreResult | SweepResult =
          scenario === "01-lost-update" || scenario === "02-write-skew"
            ? await explore(cmd, {
                binary: pgsimBin,
                upstream: scopedUpstream,
                resetSql,
                maxChoiceRuns: 1,
                maxDporRuns: 16,
                timeoutMs: 120_000,
              })
            : await sweep(cmd, {
                binary: pgsimBin,
                upstream: scopedUpstream,
                resetSql,
                faultKinds: [
                  scenario === "03-ambiguous-commit"
                    ? "ambiguous_commit"
                    : scenario === "04-timeout-recovery"
                      ? "statement_timeout"
                      : "read_only_transaction",
                ],
                ...(scenario === "03-ambiguous-commit" ? { siteKinds: ["commit_boundary"] } : {}),
                timeoutMs: 120_000,
              });

        if (mode === "buggy") {
          assert.equal(result.ok, false, `${scenario}/buggy should fail: ${JSON.stringify(result.raw)}`);
          assert.equal(result.outcome, "failure_found", `${scenario}/buggy outcome`);
          const expectedReasons: Record<ScenarioName, readonly string[]> = {
            "01-lost-update": ["lost update"],
            "02-write-skew": ["write skew"],
            "03-ambiguous-commit": ["ambiguous commit"],
            "04-timeout-recovery": ["25p02", "current transaction is aborted", "timeout recovery failed"],
            "05-failover-readonly": ["25006", "read-only transaction", "failover readonly"],
          };
          const reasonLower = (result.reason ?? "").toLowerCase();
          assert.ok(
            expectedReasons[scenario].some((sub) => reasonLower.includes(sub)),
            `${scenario}/buggy unexpected failure reason: ${String(result.reason)}`,
          );
          if ("fault" in result && result.fault !== undefined) {
            assert.match(result.fault.kind, /^[a-z]+(_[a-z]+)*$/);
          }
          if ("triggeredFault" in result && result.triggeredFault !== undefined) {
            assert.match(result.triggeredFault.kind, /^[a-z]+(_[a-z]+)*$/);
            if (result.triggeredFault.sql_fingerprint !== undefined) {
              assert.match(result.triggeredFault.sql_fingerprint, /^[0-9a-f]{16}$/);
            }
          }
        } else {
          assert.equal(result.ok, true, `${scenario}/fixed should pass: ${JSON.stringify(result.raw)}`);
          assert.equal(result.outcome, "all_passed", `${scenario}/fixed outcome`);
        }
      } finally {
        await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
        await admin.end();
      }
    }
  }
});

test("live catch -> shrink -> replay loop on lost update", async (t) => {
  const pgsimBin = process.env.PGSIM_BIN;
  const dbUrl = process.env.PGSIM_TEST_DATABASE_URL;
  if (!pgsimBin || !dbUrl) {
    t.skip("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live tests");
    return;
  }

  let pg: {
    Client: new (cfg: { connectionString: string }) => {
      connect(): Promise<void>;
      query(sql: string): Promise<unknown>;
      end(): Promise<void>;
    };
  };
  try {
    const mod = (await import("pg")) as Record<string, unknown>;
    pg = ((mod.default as Record<string, unknown> | undefined) ?? mod) as typeof pg;
  } catch {
    t.skip("pg driver is not installed");
    return;
  }

  const execFileAsync = promisify(execFile);
  const schema = `pgsim_ts_csr_${randomBytes(5).toString("hex")}`;
  const scopedUpstream = withSearchPath(dbUrl, schema);
  const setupSql =
    "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL);";
  const resetSql =
    "TRUNCATE TABLE accounts; " +
    "INSERT INTO accounts (id, balance) VALUES (1, 100);";
  const cmd = harnessCommand("01-lost-update", "buggy");
  const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "pgsim-ts-csr-"));
  const admin = new pg.Client({ connectionString: dbUrl });
  let connected = false;
  try {
    await admin.connect();
    connected = true;
    await admin.query(`CREATE SCHEMA ${schema}`);
    const rawTrace = path.join(tmpDir, "failing.trace");
    const minTrace = path.join(tmpDir, "minimal.trace");

    const caught = await explore(cmd, {
      binary: pgsimBin,
      upstream: scopedUpstream,
      setupSql,
      resetSql,
      maxChoiceRuns: 1,
      maxDporRuns: 16,
      traceOut: rawTrace,
      timeoutMs: 120_000,
    });
    assert.equal(caught.ok, false);
    assert.equal(caught.outcome, "failure_found");
    assert.equal(fs.existsSync(rawTrace), true);

    const shrunk = await shrink(rawTrace, cmd, {
      binary: pgsimBin,
      upstream: scopedUpstream,
      setupSql,
      resetSql,
      traceOut: minTrace,
      timeoutMs: 120_000,
    });
    assert.equal(shrunk.ok, true);
    assert.equal(shrunk.outcome, "reproduced");
    assert.equal(fs.existsSync(minTrace), true);

    const sidecarReplay = await ProxySidecar.replay(minTrace, {
      binary: pgsimBin,
      upstream: scopedUpstream,
      setupSql,
      resetSql,
    });
    try {
      let exitCode = 0;
      try {
        await execFileAsync(cmd[0], cmd.slice(1), {
          env: {
            ...process.env,
            PGSIM_PROXY_ADDR: sidecarReplay.proxyListen,
            PGSIM_PROXY_URL: sidecarReplay.connectionUrl(scopedUpstream, "pgsim:replay"),
            PGSIM_RPC_ADDR: sidecarReplay.rpcListen,
            PGSIM_UPSTREAM_URL: scopedUpstream,
            PGSIM_RUN_INDEX: "0",
            PGSIM_PHASE: "shrink",
            ...(shrunk.workers.length > 0 ? { PGSIM_WORKERS: shrunk.workers.join(",") } : {}),
          },
        });
      } catch (err) {
        exitCode = typeof (err as { code?: unknown }).code === "number" ? (err as { code: number }).code : 1;
      }
      assert.notEqual(exitCode, 0, "expected replayed minimal trace to reproduce lost update");
    } finally {
      await sidecarReplay.close();
    }

    const buggyReplay = await replay(minTrace, cmd, {
      binary: pgsimBin,
      upstream: scopedUpstream,
      divergence: "strict",
      setupSql,
      resetSql,
      timeoutMs: 120_000,
    });
    assert.equal(buggyReplay.ok, false);
    assert.equal(buggyReplay.outcome, "failed");

    // Replay the unshrunk trace for `fixed`: shrink can drop worker 2
    // because a single +10 delta also fails the balance==130 assertion.
    const fixedReplay = await replay(rawTrace, harnessCommand("01-lost-update", "fixed"), {
      binary: pgsimBin,
      upstream: scopedUpstream,
      divergence: "fallback",
      setupSql,
      resetSql,
      timeoutMs: 120_000,
    });
    assert.equal(fixedReplay.ok, true);
    assert.equal(fixedReplay.outcome, "passed");
  } finally {
    fs.rmSync(tmpDir, { recursive: true, force: true });
    if (connected) {
      try {
        await admin.query(`DROP SCHEMA IF EXISTS ${schema} CASCADE`);
      } finally {
        await admin.end();
      }
    }
  }
});
