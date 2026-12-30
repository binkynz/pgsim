import type { Harness } from "../../sdks/typescript/src/index.ts";

import { closeQuietly, connectClient, isConnectionResetError } from "./pg_helper.ts";
import type { PgClientLike, PgModuleLike } from "./pg_helper.ts";

const MAX_ATTEMPTS = 3;
const IDEM_KEY = "pay-001";
const AMOUNT = 50;

export const RESET_SQL =
  "CREATE TABLE IF NOT EXISTS payments (idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); " +
  "CREATE TABLE IF NOT EXISTS ledger (id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); " +
  "TRUNCATE TABLE payments, ledger RESTART IDENTITY;";

async function assertLedgerInvariant(pg: PgModuleLike, upstreamUrl: string): Promise<void> {
  const check = await connectClient(pg, upstreamUrl);
  try {
    const res = await check.query(
      "SELECT COUNT(*)::int AS cnt, COALESCE(SUM(amount), 0)::int AS total " +
        "FROM ledger WHERE idempotency_key = $1",
      [IDEM_KEY],
    );
    const count = res.rows.length === 0 ? 0 : Number(res.rows[0].cnt);
    const total = res.rows.length === 0 ? 0 : Number(res.rows[0].total);
    if (count !== 1 || total !== AMOUNT) {
      throw new Error(`ambiguous commit violated ledger invariant: count=${count}, total=${total}`);
    }
  } finally {
    await closeQuietly(check);
  }
}

export async function buggy(harness: Harness, pg: PgModuleLike): Promise<void> {
  await harness.run(async (worker) => {
    let lastErr: unknown;
    for (let attempt = 1; attempt <= MAX_ATTEMPTS; attempt += 1) {
      let client: PgClientLike | undefined;
      try {
        client = await connectClient(pg, worker.url);
        await worker.checkpoint(`attempt_${attempt}`);
        await client.query("BEGIN");
        await client.query("INSERT INTO ledger (idempotency_key, amount) VALUES ($1, $2)", [
          IDEM_KEY,
          AMOUNT,
        ]);
        await client.query("COMMIT");
        return;
      } catch (err) {
        if (!isConnectionResetError(err)) {
          throw err;
        }
        lastErr = err;
      } finally {
        await closeQuietly(client);
      }
    }
    if (lastErr !== undefined) {
      throw lastErr;
    }
  });
  await assertLedgerInvariant(pg, harness.upstreamUrlString);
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
        const inserted = await client.query(
          "INSERT INTO payments (idempotency_key, amount) " +
            "VALUES ($1, $2) ON CONFLICT (idempotency_key) DO NOTHING RETURNING idempotency_key",
          [IDEM_KEY, AMOUNT],
        );
        if (inserted.rows.length > 0) {
          await client.query("INSERT INTO ledger (idempotency_key, amount) VALUES ($1, $2)", [
            IDEM_KEY,
            AMOUNT,
          ]);
        }
        await client.query("COMMIT");
        return;
      } catch (err) {
        if (!isConnectionResetError(err)) {
          throw err;
        }
        lastErr = err;
      } finally {
        await closeQuietly(client);
      }
    }
    if (lastErr !== undefined) {
      throw lastErr;
    }
  });
  await assertLedgerInvariant(pg, harness.upstreamUrlString);
}
