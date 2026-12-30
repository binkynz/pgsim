import type { Harness, Worker } from "../../sdks/typescript/src/index.ts";

import { closeQuietly, connectClient } from "./pg_helper.ts";
import type { PgModuleLike } from "./pg_helper.ts";

export const RESET_SQL =
  "CREATE TABLE IF NOT EXISTS on_call (doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); " +
  "TRUNCATE TABLE on_call; " +
  "INSERT INTO on_call (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);";

async function assertOnCall(pg: PgModuleLike, upstreamUrl: string): Promise<void> {
  const check = await connectClient(pg, upstreamUrl);
  try {
    const res = await check.query("SELECT COUNT(*)::int AS cnt FROM on_call WHERE on_call = TRUE");
    const remaining = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
    if (remaining < 1) {
      throw new Error(`write skew detected: expected at least 1 doctor on call, got ${remaining}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

async function leaveOnCallBuggy(
  pg: PgModuleLike,
  worker: Worker,
  doctorId: number,
): Promise<void> {
  const client = await connectClient(pg, worker.url);
  try {
    await client.query("BEGIN ISOLATION LEVEL REPEATABLE READ");
    await worker.checkpoint("before_check");
    const res = await client.query("SELECT COUNT(*)::int AS cnt FROM on_call WHERE on_call = TRUE");
    const activeCount = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
    if (activeCount >= 2) {
      await worker.checkpoint("before_update");
      await client.query("UPDATE on_call SET on_call = FALSE WHERE doctor_id = $1", [doctorId]);
    }
    await client.query("COMMIT");
  } finally {
    await closeQuietly(client);
  }
}

async function leaveOnCallFixed(
  pg: PgModuleLike,
  worker: Worker,
  doctorId: number,
): Promise<void> {
  const client = await connectClient(pg, worker.url);
  try {
    await client.query("BEGIN ISOLATION LEVEL READ COMMITTED");
    await worker.checkpoint("before_check");
    const res = await client.query("SELECT doctor_id, on_call FROM on_call ORDER BY doctor_id FOR UPDATE");
    const activeCount = res.rows.filter((row) => Boolean(row.on_call)).length;
    if (activeCount >= 2) {
      await worker.checkpoint("before_update");
      await client.query("UPDATE on_call SET on_call = FALSE WHERE doctor_id = $1", [doctorId]);
    }
    await client.query("COMMIT");
  } finally {
    await closeQuietly(client);
  }
}

export async function buggy(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(
    (worker) => leaveOnCallBuggy(pg, worker, 1),
    (worker) => leaveOnCallBuggy(pg, worker, 2),
  );
  await assertOnCall(pg, harness.upstreamUrlString);
}

export async function fixed(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(
    (worker) => leaveOnCallFixed(pg, worker, 1),
    (worker) => leaveOnCallFixed(pg, worker, 2),
  );
  await assertOnCall(pg, harness.upstreamUrlString);
}
