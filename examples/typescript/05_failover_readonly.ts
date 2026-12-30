import type { Harness } from "../../sdks/typescript/src/index.ts";

import { closeQuietly, connectClient, rollbackQuietly, sqlStateOf } from "./pg_helper.ts";
import type { PgClientLike, PgModuleLike } from "./pg_helper.ts";

const MAX_ATTEMPTS = 3;
const SQLSTATE_READ_ONLY_TRANSACTION = "25006";

export const RESET_SQL =
  "CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY, status TEXT NOT NULL); " +
  "TRUNCATE TABLE orders;";

async function assertOrderCreated(pg: PgModuleLike, upstreamUrl: string): Promise<void> {
  const check = await connectClient(pg, upstreamUrl);
  try {
    const res = await check.query("SELECT status FROM orders WHERE id = 1");
    const status = res.rows.length === 0 ? undefined : res.rows[0].status;
    if (status !== "created") {
      throw new Error(`failover readonly violated invariant: status=${String(status)}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

export async function buggy(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(async (worker) => {
    const client = await connectClient(pg, worker.url);
    try {
      await worker.checkpoint("before_insert");
      await client.query("BEGIN");
      await client.query("INSERT INTO orders (id, status) VALUES (1, 'created')");
      await client.query("COMMIT");
    } finally {
      await closeQuietly(client);
    }
  });
  await assertOrderCreated(pg, harness.upstreamUrlString);
}

export async function fixed(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(async (worker) => {
    let lastErr: unknown;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
      let client: PgClientLike | undefined;
      try {
        client = await connectClient(pg, worker.url);
        await worker.checkpoint(`attempt_${attempt}`);
        await client.query("BEGIN");
        await client.query(
          "INSERT INTO orders (id, status) VALUES (1, 'created') ON CONFLICT (id) DO NOTHING",
        );
        await client.query("COMMIT");
        return;
      } catch (err) {
        if (sqlStateOf(err) !== SQLSTATE_READ_ONLY_TRANSACTION) {
          throw err;
        }
        lastErr = err;
        await rollbackQuietly(client);
      } finally {
        await closeQuietly(client);
      }
    }
    if (lastErr !== undefined) {
      throw lastErr;
    }
  });
  await assertOrderCreated(pg, harness.upstreamUrlString);
}
