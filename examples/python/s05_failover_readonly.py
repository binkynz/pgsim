"""Scenario 05: Failover read-only transaction (25006) retry on the same worker."""

from __future__ import annotations

from typing import Any

from pgsim import Harness, Worker

MAX_ATTEMPTS = 3
SQLSTATE_READ_ONLY_TRANSACTION = "25006"

RESET_SQL = (
    "CREATE TABLE IF NOT EXISTS orders (id INT PRIMARY KEY, status TEXT NOT NULL); "
    "TRUNCATE TABLE orders;"
)


def _sqlstate_of(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, "sqlstate", None)
    return sqlstate if isinstance(sqlstate, str) else None


def _rollback_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.rollback()
    except Exception:
        pass


def _close_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


def _check_order(harness: Harness, psycopg: Any) -> None:
    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute("SELECT status FROM orders WHERE id = 1").fetchone()
    if row is None or row[0] != "created":
        raise RuntimeError(
            f"failover readonly violated invariant: expected created order, got {row}"
        )


def buggy(harness: Harness, psycopg: Any) -> None:
    """Fail immediately when a write hits a read-only standby (25006)."""

    def _work(worker: Worker) -> None:
        with psycopg.connect(worker.url, autocommit=False) as conn:
            worker.checkpoint("before_insert")
            with conn.cursor() as cur:
                cur.execute("INSERT INTO orders (id, status) VALUES (1, 'created')")
            conn.commit()

    harness.run(_work)
    _check_order(harness, psycopg)


def fixed(harness: Harness, psycopg: Any) -> None:
    """Reconnect on the same worker and retry idempotently after SQLSTATE 25006."""

    def _work(worker: Worker) -> None:
        last_err: BaseException | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            conn = None
            try:
                conn = psycopg.connect(worker.url, autocommit=False)
                worker.checkpoint(f"attempt_{attempt}")
                with conn.cursor() as cur:
                    cur.execute(
                        "INSERT INTO orders (id, status) VALUES (1, 'created') "
                        "ON CONFLICT (id) DO NOTHING"
                    )
                conn.commit()
                return
            except psycopg.Error as exc:
                if _sqlstate_of(exc) != SQLSTATE_READ_ONLY_TRANSACTION:
                    raise
                last_err = exc
                _rollback_quietly(conn)
            finally:
                _close_quietly(conn)
        if last_err is not None:
            raise last_err

    harness.run(_work)
    _check_order(harness, psycopg)
