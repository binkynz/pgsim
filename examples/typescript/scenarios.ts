import { pathToFileURL } from "node:url";

import { Harness, formatPostgresEndpoint } from "../../sdks/typescript/src/index.ts";
import type { Worker } from "../../sdks/typescript/src/index.ts";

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

interface QueryResultLike {
  readonly rows: ReadonlyArray<Record<string, unknown>>;
}

interface PgClientLike {
  connect(): Promise<void>;
  query(text: string, values?: ReadonlyArray<unknown>): Promise<QueryResultLike>;
  end(): Promise<void>;
  on(event: string, listener: (...args: ReadonlyArray<unknown>) => void): unknown;
}

interface PgModuleLike {
  Client: new (config: { readonly connectionString: string }) => PgClientLike;
}

const MAX_ATTEMPTS = 3;
const SQLSTATE_STATEMENT_TIMEOUT = "57014";
const SQLSTATE_READ_ONLY_TRANSACTION = "25006";
const SCHEMA_RE = /^[A-Za-z_][A-Za-z0-9_]*$/;

export function isScenarioName(raw: string): raw is ScenarioName {
  return (SCENARIOS as ReadonlyArray<string>).includes(raw);
}

export function isScenarioMode(raw: string): raw is ScenarioMode {
  return (MODES as ReadonlyArray<string>).includes(raw);
}

export function validateSchemaName(raw: string | undefined): string | undefined {
  if (raw === undefined || raw === "") {
    return undefined;
  }
  if (!SCHEMA_RE.test(raw)) {
    throw new Error(`invalid schema name ${JSON.stringify(raw)}: expected [A-Za-z_][A-Za-z0-9_]*`);
  }
  return raw;
}

export function tableName(name: string, schema?: string): string {
  const validated = validateSchemaName(schema);
  return validated === undefined ? name : `${validated}.${name}`;
}

export function resetSqlForScenario(scenario: ScenarioName, schema?: string): string {
  switch (scenario) {
    case "01-lost-update": {
      const accounts = tableName("accounts", schema);
      return (
        `CREATE TABLE IF NOT EXISTS ${accounts} (id INT PRIMARY KEY, balance INT NOT NULL); ` +
        `TRUNCATE TABLE ${accounts}; ` +
        `INSERT INTO ${accounts} (id, balance) VALUES (1, 100);`
      );
    }
    case "02-write-skew": {
      const onCall = tableName("on_call", schema);
      return (
        `CREATE TABLE IF NOT EXISTS ${onCall} (doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); ` +
        `TRUNCATE TABLE ${onCall}; ` +
        `INSERT INTO ${onCall} (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);`
      );
    }
    case "03-ambiguous-commit": {
      const payments = tableName("payments", schema);
      const ledger = tableName("ledger", schema);
      return (
        `CREATE TABLE IF NOT EXISTS ${payments} (idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); ` +
        `CREATE TABLE IF NOT EXISTS ${ledger} (id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); ` +
        `TRUNCATE TABLE ${payments}, ${ledger} RESTART IDENTITY;`
      );
    }
    case "04-timeout-recovery": {
      const jobs = tableName("jobs", schema);
      return (
        `CREATE TABLE IF NOT EXISTS ${jobs} (id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); ` +
        `TRUNCATE TABLE ${jobs}; ` +
        `INSERT INTO ${jobs} (id, status, attempts) VALUES (1, 'pending', 0);`
      );
    }
    case "05-failover-readonly": {
      const orders = tableName("orders", schema);
      return (
        `CREATE TABLE IF NOT EXISTS ${orders} (id INT PRIMARY KEY, status TEXT NOT NULL); ` +
        `TRUNCATE TABLE ${orders};`
      );
    }
  }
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

async function loadPg(): Promise<PgModuleLike> {
  try {
    const mod = (await import("pg")) as Record<string, unknown>;
    const candidate = (mod.default as Record<string, unknown> | undefined) ?? mod;
    if (typeof candidate.Client !== "function") {
      throw new Error("pg module does not export Client");
    }
    return candidate as unknown as PgModuleLike;
  } catch (err) {
    throw new Error(
      `pg driver is required to execute live scenarios (install with: npm install pg): ${String(err)}`,
    );
  }
}

function sqlStateOf(err: unknown): string | undefined {
  if (typeof err === "object" && err !== null && "code" in err) {
    const code = (err as { code?: unknown }).code;
    return typeof code === "string" ? code : undefined;
  }
  return undefined;
}

function isConnectionResetError(err: unknown): boolean {
  const code = sqlStateOf(err);
  if (
    code === "ECONNRESET" ||
    code === "EPIPE" ||
    code === "ETIMEDOUT" ||
    code === "ECONNREFUSED"
  ) {
    return true;
  }
  const message = err instanceof Error ? err.message : String(err);
  return /connection terminated|connection closed|reset by peer|unexpected eof/i.test(message);
}

async function connectClient(pg: PgModuleLike, connectionString: string): Promise<PgClientLike> {
  const client = new pg.Client({ connectionString });
  // Prevent unhandled socket errors when pgsim drops a connection with SO_LINGER RST.
  client.on("error", () => {});
  await client.connect();
  return client;
}

async function closeQuietly(client: PgClientLike | undefined): Promise<void> {
  if (client === undefined) {
    return;
  }
  try {
    await client.end();
  } catch {
    // Ignore close errors after RST or aborted connections.
  }
}

async function rollbackQuietly(client: PgClientLike | undefined): Promise<void> {
  if (client === undefined) {
    return;
  }
  try {
    await client.query("ROLLBACK");
  } catch {
    // Ignore rollback errors if the connection is already closed.
  }
}

async function runLostUpdate(
  harness: Harness,
  pg: PgModuleLike,
  mode: ScenarioMode,
  schema: string | undefined,
): Promise<void> {
  const accounts = tableName("accounts", schema);
  const proxyUrl = formatPostgresEndpoint(harness.proxyUrl);
  const selectSql =
    mode === "fixed"
      ? `SELECT balance FROM ${accounts} WHERE id = 1 FOR UPDATE`
      : `SELECT balance FROM ${accounts} WHERE id = 1`;

  const makeWorker = (delta: number) => async (worker: Worker): Promise<void> => {
    const client = await connectClient(pg, worker.connectionUrl(proxyUrl));
    try {
      await client.query("BEGIN");
      await worker.checkpoint("before_read");
      const res = await client.query(selectSql);
      if (res.rows.length === 0) {
        throw new Error("missing account row id=1");
      }
      const nextBalance = Number(res.rows[0].balance) + delta;
      await worker.checkpoint("before_update");
      await client.query(`UPDATE ${accounts} SET balance = $1 WHERE id = 1`, [nextBalance]);
      await client.query("COMMIT");
    } finally {
      await closeQuietly(client);
    }
  };

  await harness.runWorkers({ 1: makeWorker(10), 2: makeWorker(20) });

  const check = await connectClient(pg, formatPostgresEndpoint(harness.upstreamUrl));
  try {
    const res = await check.query(`SELECT balance FROM ${accounts} WHERE id = 1`);
    const balance = res.rows.length === 0 ? NaN : Number(res.rows[0].balance);
    if (balance !== 130) {
      throw new Error(`lost update detected: expected balance=130, got ${balance}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function runWriteSkew(
  harness: Harness,
  pg: PgModuleLike,
  mode: ScenarioMode,
  schema: string | undefined,
): Promise<void> {
  const onCall = tableName("on_call", schema);
  const proxyUrl = formatPostgresEndpoint(harness.proxyUrl);

  const makeWorker = (doctorId: number) => async (worker: Worker): Promise<void> => {
    const client = await connectClient(pg, worker.connectionUrl(proxyUrl));
    try {
      let activeCount = 0;
      if (mode === "fixed") {
        await client.query("BEGIN ISOLATION LEVEL READ COMMITTED");
        await worker.checkpoint("before_check");
        const res = await client.query(
          `SELECT doctor_id, on_call FROM ${onCall} ORDER BY doctor_id FOR UPDATE`,
        );
        activeCount = res.rows.filter((row) => Boolean(row.on_call)).length;
      } else {
        await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
        await worker.checkpoint("before_check");
        const res = await client.query(`SELECT COUNT(*)::int AS cnt FROM ${onCall} WHERE on_call = TRUE`);
        activeCount = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
      }

      if (activeCount >= 2) {
        await worker.checkpoint("before_update");
        await client.query(`UPDATE ${onCall} SET on_call = FALSE WHERE doctor_id = $1`, [
          doctorId,
        ]);
      }
      await client.query("COMMIT");
    } finally {
      await closeQuietly(client);
    }
  };

  await harness.runWorkers({ 1: makeWorker(1), 2: makeWorker(2) });

  const check = await connectClient(pg, formatPostgresEndpoint(harness.upstreamUrl));
  try {
    const res = await check.query(`SELECT COUNT(*)::int AS cnt FROM ${onCall} WHERE on_call = TRUE`);
    const remaining = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
    if (remaining < 1) {
      throw new Error(`write skew detected: expected at least 1 doctor on call, got ${remaining}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function runAmbiguousCommit(
  harness: Harness,
  pg: PgModuleLike,
  mode: ScenarioMode,
  schema: string | undefined,
): Promise<void> {
  const payments = tableName("payments", schema);
  const ledger = tableName("ledger", schema);
  const proxyUrl = formatPostgresEndpoint(harness.proxyUrl);
  const idemKey = "pay-001";
  const amount = 50;

  let lastErr: unknown;
  for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
    const worker = harness.worker(attempt);
    await worker.register();
    let client: PgClientLike | undefined;
    try {
      client = await connectClient(pg, worker.connectionUrl(proxyUrl));
      await worker.checkpoint(`attempt_${attempt}`);
      await client.query("BEGIN");
      if (mode === "fixed") {
        const inserted = await client.query(
          `INSERT INTO ${payments} (idempotency_key, amount) ` +
            `VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key`,
          [idemKey, amount],
        );
        if (inserted.rows.length > 0) {
          await client.query(
            `INSERT INTO ${ledger} (idempotency_key, amount) VALUES ($1, $2)`,
            [idemKey, amount],
          );
        }
      } else {
        await client.query(
          `INSERT INTO ${ledger} (idempotency_key, amount) VALUES ($1, $2)`,
          [idemKey, amount],
        );
      }
      await client.query("COMMIT");
      lastErr = undefined;
      break;
    } catch (err) {
      if (!isConnectionResetError(err)) {
        throw err;
      }
      lastErr = err;
    } finally {
      await closeQuietly(client);
      try {
        await worker.done();
      } catch {
        // Preserve primary error if proxy already terminated this worker.
      }
    }
  }
  if (lastErr !== undefined) {
    throw lastErr;
  }

  const check = await connectClient(pg, formatPostgresEndpoint(harness.upstreamUrl));
  try {
    const res = await check.query(
      `SELECT COUNT(*)::int AS cnt, COALESCE(SUM(amount), 0)::int AS total ` +
        `FROM ${ledger} WHERE idempotency_key = $1`,
      [idemKey],
    );
    const count = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
    const total = res.rows.length === 0 ? 0 : Number(res.rows[0].total);
    if (count !== 1 || total !== amount) {
      throw new Error(`ambiguous commit violated ledger invariant: count=${count}, total=${total}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function runTimeoutRecovery(
  harness: Harness,
  pg: PgModuleLike,
  mode: ScenarioMode,
  schema: string | undefined,
): Promise<void> {
  const jobs = tableName("jobs", schema);
  const proxyUrl = formatPostgresEndpoint(harness.proxyUrl);

  await harness.runWorkers({
    1: async (worker: Worker): Promise<void> => {
      const client = await connectClient(pg, worker.connectionUrl(proxyUrl));
      try {
        if (mode === "buggy") {
          await worker.checkpoint("before_claim");
          await client.query("BEGIN");
          try {
            await client.query(
              `UPDATE ${jobs} SET status = 'running', attempts = attempts + 1 WHERE id = 1`,
            );
          } catch (err) {
            if (sqlStateOf(err) !== SQLSTATE_STATEMENT_TIMEOUT) {
              throw err;
            }
            // Bug: ignore 57014 without ROLLBACK so the next query hits 25P02.
          }
          try {
            await client.query(`UPDATE ${jobs} SET status = 'done' WHERE id = 1`);
          } catch (err) {
            await rollbackQuietly(client);
            throw err;
          }
          await client.query("COMMIT");
          return;
        }

        let lastErr: unknown;
        for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
          try {
            await worker.checkpoint(`attempt_${attempt}`);
            await client.query("BEGIN");
            await client.query(
              `UPDATE ${jobs} SET status = 'running', attempts = attempts + 1 ` +
                `WHERE id = 1 AND status = 'pending'`,
            );
            await client.query(
              `UPDATE ${jobs} SET status = 'done' ` +
                `WHERE id = 1 AND status IN ('pending', 'running')`,
            );
            await client.query("COMMIT");
            return;
          } catch (err) {
            if (sqlStateOf(err) !== SQLSTATE_STATEMENT_TIMEOUT) {
              throw err;
            }
            lastErr = err;
            await rollbackQuietly(client);
          }
        }
        if (lastErr !== undefined) {
          throw lastErr;
        }
      } finally {
        await closeQuietly(client);
      }
    },
  });

  const check = await connectClient(pg, formatPostgresEndpoint(harness.upstreamUrl));
  try {
    const res = await check.query(`SELECT status, attempts FROM ${jobs} WHERE id = 1`);
    const status = res.rows.length === 0 ? undefined : res.rows[0].status;
    const attempts = res.rows.length === 0 ? 0 : Number(res.rows[0].attempts);
    if (status !== "done" || attempts < 1) {
      throw new Error(`timeout recovery failed: status=${String(status)}, attempts=${attempts}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function runFailoverReadonly(
  harness: Harness,
  pg: PgModuleLike,
  mode: ScenarioMode,
  schema: string | undefined,
): Promise<void> {
  const orders = tableName("orders", schema);
  const proxyUrl = formatPostgresEndpoint(harness.proxyUrl);

  if (mode === "buggy") {
    await harness.runWorkers({
      1: async (worker: Worker): Promise<void> => {
        const client = await connectClient(pg, worker.connectionUrl(proxyUrl));
        try {
          await worker.checkpoint("before_insert");
          await client.query("BEGIN");
          await client.query(`INSERT INTO ${orders} (id, status) VALUES (1, 'created')`);
          await client.query("COMMIT");
        } finally {
          await closeQuietly(client);
        }
      },
    });
  } else {
    let lastErr: unknown;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
      const worker = harness.worker(attempt);
      await worker.register();
      let client: PgClientLike | undefined;
      try {
        client = await connectClient(pg, worker.connectionUrl(proxyUrl));
        await worker.checkpoint(`attempt_${attempt}`);
        await client.query("BEGIN");
        await client.query(
          `INSERT INTO ${orders} (id, status) VALUES (1, 'created') ON CONFLICT (id) DO NOTHING`,
        );
        await client.query("COMMIT");
        lastErr = undefined;
        break;
      } catch (err) {
        if (sqlStateOf(err) !== SQLSTATE_READ_ONLY_TRANSACTION) {
          throw err;
        }
        lastErr = err;
        await rollbackQuietly(client);
      } finally {
        await closeQuietly(client);
        try {
          await worker.done();
        } catch {
          // Preserve primary error if proxy already terminated this worker.
        }
      }
    }
    if (lastErr !== undefined) {
      throw lastErr;
    }
  }

  const check = await connectClient(pg, formatPostgresEndpoint(harness.upstreamUrl));
  try {
    const res = await check.query(`SELECT status FROM ${orders} WHERE id = 1`);
    const status = res.rows.length === 0 ? undefined : res.rows[0].status;
    if (status !== "created") {
      throw new Error(`failover readonly violated invariant: status=${String(status)}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

export async function runScenario(
  scenario: ScenarioName,
  mode: ScenarioMode,
  schema?: string,
): Promise<void> {
  const validatedSchema = validateSchemaName(schema);
  const pg = await loadPg();
  const harness = await Harness.fromEnv();
  try {
    switch (scenario) {
      case "01-lost-update":
        await runLostUpdate(harness, pg, mode, validatedSchema);
        break;
      case "02-write-skew":
        await runWriteSkew(harness, pg, mode, validatedSchema);
        break;
      case "03-ambiguous-commit":
        await runAmbiguousCommit(harness, pg, mode, validatedSchema);
        break;
      case "04-timeout-recovery":
        await runTimeoutRecovery(harness, pg, mode, validatedSchema);
        break;
      case "05-failover-readonly":
        await runFailoverReadonly(harness, pg, mode, validatedSchema);
        break;
    }
  } finally {
    harness.close();
  }
}

async function main(): Promise<void> {
  const parsed = parseCliArgs(process.argv.slice(2));
  await runScenario(parsed.scenario, parsed.mode, process.env.PGSIM_EXAMPLE_SCHEMA);
}

const isEntrypoint =
  process.argv[1] !== undefined && import.meta.url === pathToFileURL(process.argv[1]).href;

if (isEntrypoint) {
  main().catch((err) => {
    const message = err instanceof Error ? err.message : String(err);
    process.stderr.write(`${message}\n`);
    process.exitCode = 1;
  });
}
