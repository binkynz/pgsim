"""Scenario 01: Lost update under READ COMMITTED without row locking."""

from __future__ import annotations

from typing import Any

from pgsim import Harness, Worker

RESET_SQL = (
    "CREATE TABLE IF NOT EXISTS accounts (id INT PRIMARY KEY, balance INT NOT NULL); "
    "TRUNCATE TABLE accounts; "
    "INSERT INTO accounts (id, balance) VALUES (1, 100);"
)


def _check_balance(harness: Harness, psycopg: Any) -> None:
    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute("SELECT balance FROM accounts WHERE id = 1").fetchone()
    if row is None or int(row[0]) != 130:
        raise RuntimeError(f"lost update detected: expected balance=130, got {row}")


def buggy(harness: Harness, psycopg: Any) -> None:
    """Read-modify-write without ``FOR UPDATE`` loses one concurrent update."""

    def make_worker(delta: int):
        def _work(worker: Worker) -> None:
            with psycopg.connect(worker.url, autocommit=False) as conn:
                worker.checkpoint("before_read")
                with conn.cursor() as cur:
                    cur.execute("SELECT balance FROM accounts WHERE id = 1")
                    row = cur.fetchone()
                    if row is None:
                        raise RuntimeError("missing account row id=1")
                    new_balance = int(row[0]) + delta
                    worker.checkpoint("before_update")
                    cur.execute(
                        "UPDATE accounts SET balance = %s WHERE id = 1",
                        (new_balance,),
                    )
                conn.commit()

        return _work

    harness.run(make_worker(10), make_worker(20))
    _check_balance(harness, psycopg)


def fixed(harness: Harness, psycopg: Any) -> None:
    """Acquire ``FOR UPDATE`` before computing the new balance."""

    def make_worker(delta: int):
        def _work(worker: Worker) -> None:
            with psycopg.connect(worker.url, autocommit=False) as conn:
                worker.checkpoint("before_read")
                with conn.cursor() as cur:
                    cur.execute("SELECT balance FROM accounts WHERE id = 1 FOR UPDATE")
                    row = cur.fetchone()
                    if row is None:
                        raise RuntimeError("missing account row id=1")
                    new_balance = int(row[0]) + delta
                    worker.checkpoint("before_update")
                    cur.execute(
                        "UPDATE accounts SET balance = %s WHERE id = 1",
                        (new_balance,),
                    )
                conn.commit()

        return _work

    harness.run(make_worker(10), make_worker(20))
    _check_balance(harness, psycopg)
