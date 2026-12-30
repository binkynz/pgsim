import type { Harness } from "../../sdks/typescript/src/index.ts";

import { closeQuietly, connectClient, rollbackQuietly, sqlStateOf } from "./pg_helper.ts";
import type { PgModuleLike } from "./pg_helper.ts";

const MAX_ATTEMPTS = 3;
const SQLSTATE_STATEMENT_TIMEOUT = "57014";

export const RESET_SQL =
  "CREATE TABLE IF NOT EXISTS jobs (id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); " +
  "TRUNCATE TABLE jobs; " +
  "INSERT INTO jobs (id, status, attempts) VALUES (1, 'pending', 0);";

async function assertJobDone(pg: PgModuleLike, upstreamUrl: string): Promise<void> {
  const check = await connectClient(pg, upstreamUrl);
  try {
    const res = await check.query("SELECT status, attempts FROM jobs WHERE id = 1");
    const status = res.rows.length === 0 ? undefined : res.rows[0].status;
    const attempts = res.rows.length === 0 ? 0 : Number(res.rows[0].attempts);
    if (status !== "done" || attempts < 1) {
      throw new Error(`timeout recovery failed: status=${String(status)}, attempts=${attempts}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

export async function buggy(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(async (worker) => {
    const client = await connectClient(pg, worker.url);
    try {
      await worker.checkpoint("before_claim");
      await client.query("BEGIN");
      try {
        await client.query("UPDATE jobs SET status = 'running', attempts = attempts + 1 WHERE id = 1");
      } catch (err) {
        if (sqlStateOf(err) !== SQLSTATE_STATEMENT_TIMEOUT) {
          throw err;
        }
        // Bug: ignore 57014 without ROLLBACK so the next query hits 25P02.
      }
      try {
        await client.query("UPDATE jobs SET status = 'done' WHERE id = 1");
      } catch (err) {
        await rollbackQuietly(client);
        throw err;
      }
      await client.query("COMMIT");
    } finally {
      await closeQuietly(client);
    }
  });
  await assertJobDone(pg, harness.upstreamUrlString);
}

export async function fixed(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(async (worker) => {
    const client = await connectClient(pg, worker.url);
    try {
      let lastErr: unknown;
      for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
        try {
          await worker.checkpoint(`attempt_${attempt}`);
          await client.query("BEGIN");
          await client.query(
            "UPDATE jobs SET status = 'running', attempts = attempts + 1 " +
              "WHERE id = 1 AND status = 'pending'",
          );
          await client.query(
            "UPDATE jobs SET status = 'done' WHERE id = 1 AND status IN ('pending', 'running')",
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
  });
  await assertJobDone(pg, harness.upstreamUrlString);
}
