"""Scenario 02: Write skew across rows under REPEATABLE READ snapshot isolation."""

from __future__ import annotations

from typing import Any

from pgsim import Harness, Worker

RESET_SQL = (
    "CREATE TABLE IF NOT EXISTS on_call (doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); "
    "TRUNCATE TABLE on_call; "
    "INSERT INTO on_call (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);"
)


def _check_on_call(harness: Harness, psycopg: Any) -> None:
    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute("SELECT COUNT(*) FROM on_call WHERE on_call = TRUE").fetchone()
    remaining = int(row[0]) if row is not None else 0
    if remaining < 1:
        raise RuntimeError(
            f"write skew detected: expected at least 1 doctor on call, got {remaining}"
        )


def buggy(harness: Harness, psycopg: Any) -> None:
    """Count under REPEATABLE READ without row locks lets both doctors go off call."""

    def make_worker(doctor_id: int):
        def _work(worker: Worker) -> None:
            with psycopg.connect(worker.url, autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                    cur.execute("SELECT COUNT(*) FROM on_call WHERE on_call = TRUE")
                    row = cur.fetchone()
                    active_count = int(row[0]) if row is not None else 0

                    worker.checkpoint("before_check")
                    if active_count >= 2:
                        worker.checkpoint("before_update")
                        cur.execute(
                            "UPDATE on_call SET on_call = FALSE WHERE doctor_id = %s",
                            (doctor_id,),
                        )
                conn.commit()

        return _work

    harness.run(make_worker(1), make_worker(2))
    _check_on_call(harness, psycopg)


def fixed(harness: Harness, psycopg: Any) -> None:
    """Lock the candidate rows in a consistent order with ``FOR UPDATE``."""

    def make_worker(doctor_id: int):
        def _work(worker: Worker) -> None:
            with psycopg.connect(worker.url, autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                    cur.execute(
                        "SELECT doctor_id, on_call FROM on_call ORDER BY doctor_id FOR UPDATE"
                    )
                    active_count = sum(1 for _, flag in cur.fetchall() if flag)

                    worker.checkpoint("before_check")
                    if active_count >= 2:
                        worker.checkpoint("before_update")
                        cur.execute(
                            "UPDATE on_call SET on_call = FALSE WHERE doctor_id = %s",
                            (doctor_id,),
                        )
                conn.commit()

        return _work

    harness.run(make_worker(1), make_worker(2))
    _check_on_call(harness, psycopg)
