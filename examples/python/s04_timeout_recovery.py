"""Scenario 04: Statement timeout (57014) recovery inside a transaction."""

from __future__ import annotations

from typing import Any

from pgsim import Harness, Worker

MAX_ATTEMPTS = 3
SQLSTATE_STATEMENT_TIMEOUT = "57014"

RESET_SQL = (
    "CREATE TABLE IF NOT EXISTS jobs (id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); "
    "TRUNCATE TABLE jobs; "
    "INSERT INTO jobs (id, status, attempts) VALUES (1, 'pending', 0);"
)


def _sqlstate_of(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, "sqlstate", None)
    return sqlstate if isinstance(sqlstate, str) else None


def _rollback_quietly(conn: Any) -> None:
    try:
        conn.rollback()
    except Exception:
        pass


def _check_job(harness: Harness, psycopg: Any) -> None:
    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute("SELECT status, attempts FROM jobs WHERE id = 1").fetchone()
    if row is None or row[0] != "done" or int(row[1]) < 1:
        raise RuntimeError(f"timeout recovery failed: expected done job, got {row}")


def buggy(harness: Harness, psycopg: Any) -> None:
    """Swallow 57014 without ROLLBACK so the next query fails with 25P02."""

    def _work(worker: Worker) -> None:
        with psycopg.connect(worker.url, autocommit=False) as conn:
            worker.checkpoint("before_claim")
            with conn.cursor() as cur:
                try:
                    cur.execute(
                        "UPDATE jobs SET status = 'running', attempts = attempts + 1 WHERE id = 1"
                    )
                except psycopg.Error as exc:
                    if _sqlstate_of(exc) != SQLSTATE_STATEMENT_TIMEOUT:
                        raise
                    # Bug: ignore 57014 without ROLLBACK so the next query hits 25P02.
                try:
                    cur.execute("UPDATE jobs SET status = 'done' WHERE id = 1")
                except psycopg.Error:
                    _rollback_quietly(conn)
                    raise
            conn.commit()

    harness.run(_work)
    _check_job(harness, psycopg)


def fixed(harness: Harness, psycopg: Any) -> None:
    """Roll back the aborted transaction on 57014 and retry cleanly."""

    def _work(worker: Worker) -> None:
        with psycopg.connect(worker.url, autocommit=False) as conn:
            last_err: BaseException | None = None
            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    worker.checkpoint(f"attempt_{attempt}")
                    with conn.cursor() as cur:
                        cur.execute(
                            "UPDATE jobs SET status = 'running', attempts = attempts + 1 "
                            "WHERE id = 1 AND status = 'pending'"
                        )
                        cur.execute(
                            "UPDATE jobs SET status = 'done' "
                            "WHERE id = 1 AND status IN ('pending', 'running')"
                        )
                    conn.commit()
                    return
                except psycopg.Error as exc:
                    if _sqlstate_of(exc) != SQLSTATE_STATEMENT_TIMEOUT:
                        raise
                    last_err = exc
                    _rollback_quietly(conn)
            if last_err is not None:
                raise last_err

    harness.run(_work)
    _check_job(harness, psycopg)
