"""Scenario 03: Ambiguous commit recovery with and without an idempotency key."""

from __future__ import annotations

from typing import Any

from pgsim import Harness, Worker

MAX_ATTEMPTS = 3
IDEMPOTENCY_KEY = "pay-001"
AMOUNT = 50

RESET_SQL = (
    "CREATE TABLE IF NOT EXISTS payments (idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); "
    "CREATE TABLE IF NOT EXISTS ledger "
    "(id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); "
    "TRUNCATE TABLE payments, ledger RESTART IDENTITY;"
)


def _close_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


def _check_ledger(harness: Harness, psycopg: Any) -> None:
    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(
            "SELECT COUNT(*), COALESCE(SUM(amount), 0) "
            "FROM ledger WHERE idempotency_key = %s",
            (IDEMPOTENCY_KEY,),
        ).fetchone()
    count = int(row[0]) if row is not None else 0
    total = int(row[1]) if row is not None else 0
    if count != 1 or total != AMOUNT:
        raise RuntimeError(
            f"ambiguous commit violated ledger invariant: count={count}, total={total}"
        )


def buggy(harness: Harness, psycopg: Any) -> None:
    """Retry blindly on disconnect without an idempotency key, duplicating ledger rows."""

    def _work(worker: Worker) -> None:
        last_err: BaseException | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            conn = None
            try:
                conn = psycopg.connect(worker.url, autocommit=False)
                worker.checkpoint(f"attempt_{attempt}")
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO ledger (idempotency_key, amount) VALUES (%s, %s)",
                        (IDEMPOTENCY_KEY, AMOUNT),
                    )
                conn.commit()
                return
            except (psycopg.OperationalError, psycopg.InterfaceError, OSError) as exc:
                last_err = exc
            finally:
                _close_quietly(conn)
        if last_err is not None:
            raise last_err

    harness.run(_work)
    _check_ledger(harness, psycopg)


def fixed(harness: Harness, psycopg: Any) -> None:
    """Guard the ledger insert with an atomic idempotency row on retry."""

    def _work(worker: Worker) -> None:
        last_err: BaseException | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            conn = None
            try:
                conn = psycopg.connect(worker.url, autocommit=False)
                worker.checkpoint(f"attempt_{attempt}")
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO payments (idempotency_key, amount) "
                        "VALUES (%s, %s) "
                        "ON CONFLICT (idempotency_key) DO NOTHING "
                        "RETURNING idempotency_key",
                        (IDEMPOTENCY_KEY, AMOUNT),
                    )
                    if cur.fetchone() is not None:
                        cur.execute(
                            "INSERT INTO ledger (idempotency_key, amount) VALUES (%s, %s)",
                            (IDEMPOTENCY_KEY, AMOUNT),
                        )
                conn.commit()
                return
            except (psycopg.OperationalError, psycopg.InterfaceError, OSError) as exc:
                last_err = exc
            finally:
                _close_quietly(conn)
        if last_err is not None:
            raise last_err

    harness.run(_work)
    _check_ledger(harness, psycopg)
