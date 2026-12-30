import type { Harness, Worker } from "../../sdks/typescript/src/index.ts";

import { closeQuietly, connectClient } from "./pg_helper.ts";
import type { PgModuleLike } from "./pg_helper.ts";

export const RESET_SQL =
  "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL); " +
  "TRUNCATE TABLE accounts; " +
  "INSERT INTO accounts (id, balance) VALUES (1, 100);";

async function assertBalance(pg: PgModuleLike, upstreamUrl: string): Promise<void> {
  const check = await connectClient(pg, upstreamUrl);
  try {
    const res = await check.query("SELECT balance FROM accounts WHERE id = 1");
    const balance = res.rows.length === 0 ? NaN : Number(res.rows[0].balance);
    if (balance !== 130) {
      throw new Error(`lost update detected: expected balance=130, got ${balance}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function transferWithSelect(
  pg: PgModuleLike,
  worker: Worker,
  selectSql: string,
  delta: number,
): Promise<void> {
  const client = await connectClient(pg, worker.url);
  try {
    await client.query("BEGIN");
    await worker.checkpoint("before_read");
    const res = await client.query(selectSql);
    if (res.rows.length === 0) {
      throw new Error("missing account row id=1");
    }
    const nextBalance = Number(res.rows[0].balance) + delta;
    await worker.checkpoint("before_update");
    await client.query("UPDATE accounts SET balance = $1 WHERE id = 1", [nextBalance]);
    await client.query("COMMIT");
  } finally {
    await closeQuietly(client);
  }
}

export async function buggy(harness: Harness, pg: PgModuleLike): Promise<void> {
  const selectSql = "SELECT balance FROM accounts WHERE id = 1";
  await harness.run(
    (worker) => transferWithSelect(pg, worker, selectSql, 10),
    (worker) => transferWithSelect(pg, worker, selectSql, 20),
  );
  await assertBalance(pg, harness.upstreamUrlString);
}

export async function fixed(harness: Harness, pg: PgModuleLike): Promise<void> {
  const selectSql = "SELECT balance FROM accounts WHERE id = 1 FOR UPDATE";
  await harness.run(
    (worker) => transferWithSelect(pg, worker, selectSql, 10),
    (worker) => transferWithSelect(pg, worker, selectSql, 20),
  );
  await assertBalance(pg, harness.upstreamUrlString);
}
