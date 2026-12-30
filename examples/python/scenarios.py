"""Five canonical PostgreSQL concurrency and fault-recovery examples for pgsim."""

from __future__ import annotations

import argparse
import os
import re
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

try:
    from pgsim import Harness, Worker
except ImportError:  # pragma: no cover - fallback when SDK is not installed editable
    _SDKS_PYTHON = Path(__file__).resolve().parents[2] / "sdks" / "python"
    if str(_SDKS_PYTHON) not in sys.path:
        sys.path.insert(0, str(_SDKS_PYTHON))
    from pgsim import Harness, Worker

SCENARIOS: tuple[str, ...] = (
    "01-lost-update",
    "02-write-skew",
    "03-ambiguous-commit",
    "04-timeout-recovery",
    "05-failover-readonly",
)
MODES: tuple[str, ...] = ("buggy", "fixed")
MAX_ATTEMPTS = 3
SQLSTATE_STATEMENT_TIMEOUT = "57014"
SQLSTATE_READ_ONLY_TRANSACTION = "25006"
_SCHEMA_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class InvariantError(RuntimeError):
    """Raised when a scenario finishes with a violated database invariant."""


def validate_schema_name(raw: str | None) -> str | None:
    """Validate an optional PostgreSQL schema identifier."""
    if raw is None or raw == "":
        return None
    if not _SCHEMA_RE.fullmatch(raw):
        raise ValueError(f"invalid schema name {raw!r}: expected [A-Za-z_][A-Za-z0-9_]*")
    return raw


def table_name(name: str, schema: str | None = None) -> str:
    """Return a qualified table identifier when ``schema`` is configured."""
    validated = validate_schema_name(schema)
    return f"{validated}.{name}" if validated else name


def reset_sql_for_scenario(scenario: str, schema: str | None = None) -> str:
    """Return idempotent setup/reset SQL suitable for ``pgsim --reset-sql``."""
    if scenario not in SCENARIOS:
        raise ValueError(f"unknown scenario {scenario!r}")

    if scenario == "01-lost-update":
        accounts = table_name("accounts", schema)
        return (
            f"CREATE TABLE IF NOT EXISTS {accounts} "
            "(id INT PRIMARY KEY, balance INT NOT NULL); "
            f"TRUNCATE TABLE {accounts}; "
            f"INSERT INTO {accounts} (id, balance) VALUES (1, 100);"
        )

    if scenario == "02-write-skew":
        on_call = table_name("on_call", schema)
        return (
            f"CREATE TABLE IF NOT EXISTS {on_call} "
            "(doctor_id INT PRIMARY KEY, on_call BOOLEAN NOT NULL); "
            f"TRUNCATE TABLE {on_call}; "
            f"INSERT INTO {on_call} (doctor_id, on_call) VALUES (1, TRUE), (2, TRUE);"
        )

    if scenario == "03-ambiguous-commit":
        payments = table_name("payments", schema)
        ledger = table_name("ledger", schema)
        return (
            f"CREATE TABLE IF NOT EXISTS {payments} "
            "(idempotency_key TEXT PRIMARY KEY, amount INT NOT NULL); "
            f"CREATE TABLE IF NOT EXISTS {ledger} "
            "(id SERIAL PRIMARY KEY, idempotency_key TEXT NOT NULL, amount INT NOT NULL); "
            f"TRUNCATE TABLE {payments}, {ledger} RESTART IDENTITY;"
        )

    if scenario == "04-timeout-recovery":
        jobs = table_name("jobs", schema)
        return (
            f"CREATE TABLE IF NOT EXISTS {jobs} "
            "(id INT PRIMARY KEY, status TEXT NOT NULL, attempts INT NOT NULL); "
            f"TRUNCATE TABLE {jobs}; "
            f"INSERT INTO {jobs} (id, status, attempts) VALUES (1, 'pending', 0);"
        )

    orders = table_name("orders", schema)
    return (
        f"CREATE TABLE IF NOT EXISTS {orders} "
        "(id INT PRIMARY KEY, status TEXT NOT NULL); "
        f"TRUNCATE TABLE {orders};"
    )


def build_parser() -> argparse.ArgumentParser:
    """Build the CLI argument parser for ``scenarios.py``."""
    parser = argparse.ArgumentParser(
        description="Run a canonical pgsim Python example scenario."
    )
    parser.add_argument(
        "--scenario",
        required=True,
        choices=SCENARIOS,
        help="Canonical scenario identifier.",
    )
    parser.add_argument(
        "--mode",
        required=True,
        choices=MODES,
        help="Run the buggy implementation or the fixed implementation.",
    )
    return parser


def parse_args(argv: Sequence[str] | None = None) -> argparse.Namespace:
    """Parse and validate CLI arguments."""
    return build_parser().parse_args(argv)


def _import_psycopg() -> Any:
    try:
        import psycopg  # type: ignore[import-not-found]
    except ImportError as exc:
        raise RuntimeError(
            "psycopg (psycopg3) is required to execute live scenarios; "
            "install with: pip install 'psycopg[binary]>=3.2'"
        ) from exc
    return psycopg


def _sqlstate_of(exc: BaseException) -> str | None:
    sqlstate = getattr(exc, "sqlstate", None)
    return sqlstate if isinstance(sqlstate, str) else None


def _is_connection_reset_error(psycopg: Any, exc: BaseException) -> bool:
    return isinstance(exc, (psycopg.OperationalError, psycopg.InterfaceError, OSError))


def _close_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.close()
    except Exception:
        pass


def _rollback_quietly(conn: Any) -> None:
    if conn is None:
        return
    try:
        conn.rollback()
    except Exception:
        pass


def _run_lost_update(
    harness: Harness,
    psycopg: Any,
    mode: str,
    schema: str | None,
) -> None:
    accounts = table_name("accounts", schema)
    select_sql = (
        f"SELECT balance FROM {accounts} WHERE id = 1 FOR UPDATE"
        if mode == "fixed"
        else f"SELECT balance FROM {accounts} WHERE id = 1"
    )

    def make_worker(delta: int):
        def _work(worker: Worker) -> None:
            conn = psycopg.connect(
                worker.connection_url(harness.proxy_url),
                autocommit=False,
            )
            try:
                worker.checkpoint("before_read")
                with conn.cursor() as cur:
                    cur.execute(select_sql)
                    row = cur.fetchone()
                    if row is None:
                        raise InvariantError("missing account row id=1")
                    new_balance = int(row[0]) + delta
                    worker.checkpoint("before_update")
                    cur.execute(
                        f"UPDATE {accounts} SET balance = %s WHERE id = 1",
                        (new_balance,),
                    )
                conn.commit()
            finally:
                _close_quietly(conn)

        return _work

    harness.run_workers({1: make_worker(10), 2: make_worker(20)})

    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(f"SELECT balance FROM {accounts} WHERE id = 1").fetchone()
    if row is None or int(row[0]) != 130:
        raise InvariantError(f"lost update detected: expected balance=130, got {row}")


def _run_write_skew(
    harness: Harness,
    psycopg: Any,
    mode: str,
    schema: str | None,
) -> None:
    on_call = table_name("on_call", schema)

    def make_worker(doctor_id: int):
        def _work(worker: Worker) -> None:
            conn = psycopg.connect(
                worker.connection_url(harness.proxy_url),
                autocommit=False,
            )
            try:
                with conn.cursor() as cur:
                    if mode == "fixed":
                        cur.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                        cur.execute(
                            f"SELECT doctor_id, on_call FROM {on_call} "
                            "ORDER BY doctor_id FOR UPDATE"
                        )
                        active_count = sum(1 for _, flag in cur.fetchall() if flag)
                    else:
                        cur.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
                        cur.execute(
                            f"SELECT COUNT(*) FROM {on_call} WHERE on_call = TRUE"
                        )
                        row = cur.fetchone()
                        active_count = int(row[0]) if row is not None else 0

                    worker.checkpoint("before_check")
                    if active_count >= 2:
                        worker.checkpoint("before_update")
                        cur.execute(
                            f"UPDATE {on_call} SET on_call = FALSE WHERE doctor_id = %s",
                            (doctor_id,),
                        )
                conn.commit()
            finally:
                _close_quietly(conn)

        return _work

    harness.run_workers({1: make_worker(1), 2: make_worker(2)})

    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(
            f"SELECT COUNT(*) FROM {on_call} WHERE on_call = TRUE"
        ).fetchone()
    remaining = int(row[0]) if row is not None else 0
    if remaining < 1:
        raise InvariantError(
            f"write skew detected: expected at least 1 doctor on call, got {remaining}"
        )


def _run_ambiguous_commit(
    harness: Harness,
    psycopg: Any,
    mode: str,
    schema: str | None,
) -> None:
    payments = table_name("payments", schema)
    ledger = table_name("ledger", schema)
    idem_key = "pay-001"
    amount = 50

    last_err: BaseException | None = None
    for attempt in range(1, MAX_ATTEMPTS + 1):
        worker = harness.worker(attempt)
        worker.register()
        conn = None
        try:
            conn = psycopg.connect(
                worker.connection_url(harness.proxy_url),
                autocommit=False,
            )
            worker.checkpoint(f"attempt_{attempt}")
            with conn.cursor() as cur:
                if mode == "fixed":
                    cur.execute(
                        f"INSERT INTO {payments} (idempotency_key, amount) "
                        "VALUES (%s, %s) "
                        "ON CONFLICT (idempotency_key) DO NOTHING "
                        "RETURNING idempotency_key",
                        (idem_key, amount),
                    )
                    if cur.fetchone() is not None:
                        cur.execute(
                            f"INSERT INTO {ledger} (idempotency_key, amount) "
                            "VALUES (%s, %s)",
                            (idem_key, amount),
                        )
                else:
                    cur.execute(
                        f"INSERT INTO {ledger} (idempotency_key, amount) "
                        "VALUES (%s, %s)",
                        (idem_key, amount),
                    )
            conn.commit()
            last_err = None
            break
        except Exception as exc:
            if not _is_connection_reset_error(psycopg, exc):
                raise
            last_err = exc
        finally:
            _close_quietly(conn)
            try:
                worker.done()
            except Exception:
                pass

    if last_err is not None:
        raise last_err

    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(
            f"SELECT COUNT(*), COALESCE(SUM(amount), 0) "
            f"FROM {ledger} WHERE idempotency_key = %s",
            (idem_key,),
        ).fetchone()
    count = int(row[0]) if row is not None else 0
    total = int(row[1]) if row is not None else 0
    if count != 1 or total != amount:
        raise InvariantError(
            f"ambiguous commit violated ledger invariant: count={count}, total={total}"
        )


def _run_timeout_recovery(
    harness: Harness,
    psycopg: Any,
    mode: str,
    schema: str | None,
) -> None:
    jobs = table_name("jobs", schema)

    def _work(worker: Worker) -> None:
        conn = psycopg.connect(
            worker.connection_url(harness.proxy_url),
            autocommit=False,
        )
        try:
            if mode == "buggy":
                worker.checkpoint("before_claim")
                with conn.cursor() as cur:
                    try:
                        cur.execute(
                            f"UPDATE {jobs} "
                            "SET status = 'running', attempts = attempts + 1 WHERE id = 1"
                        )
                    except psycopg.Error as exc:
                        if _sqlstate_of(exc) != SQLSTATE_STATEMENT_TIMEOUT:
                            raise
                        # Bug: ignore 57014 without ROLLBACK so the next query hits 25P02.
                    try:
                        cur.execute(f"UPDATE {jobs} SET status = 'done' WHERE id = 1")
                    except psycopg.Error:
                        _rollback_quietly(conn)
                        raise
                conn.commit()
                return

            last_err: BaseException | None = None
            for attempt in range(1, MAX_ATTEMPTS + 1):
                try:
                    worker.checkpoint(f"attempt_{attempt}")
                    with conn.cursor() as cur:
                        cur.execute(
                            f"UPDATE {jobs} "
                            "SET status = 'running', attempts = attempts + 1 "
                            "WHERE id = 1 AND status = 'pending'"
                        )
                        cur.execute(
                            f"UPDATE {jobs} "
                            "SET status = 'done' "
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
        finally:
            _close_quietly(conn)

    harness.run_workers({1: _work})

    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(
            f"SELECT status, attempts FROM {jobs} WHERE id = 1"
        ).fetchone()
    if row is None or row[0] != "done" or int(row[1]) < 1:
        raise InvariantError(f"timeout recovery failed: expected done job, got {row}")


def _run_failover_readonly(
    harness: Harness,
    psycopg: Any,
    mode: str,
    schema: str | None,
) -> None:
    orders = table_name("orders", schema)

    if mode == "buggy":
        def _buggy(worker: Worker) -> None:
            conn = psycopg.connect(
                worker.connection_url(harness.proxy_url),
                autocommit=False,
            )
            try:
                worker.checkpoint("before_insert")
                with conn.cursor() as cur:
                    cur.execute(
                        f"INSERT INTO {orders} (id, status) VALUES (1, 'created')"
                    )
                conn.commit()
            finally:
                _close_quietly(conn)

        harness.run_workers({1: _buggy})
    else:
        last_err: BaseException | None = None
        for attempt in range(1, MAX_ATTEMPTS + 1):
            worker = harness.worker(attempt)
            worker.register()
            conn = None
            try:
                conn = psycopg.connect(
                    worker.connection_url(harness.proxy_url),
                    autocommit=False,
                )
                worker.checkpoint(f"attempt_{attempt}")
                with conn.cursor() as cur:
                    cur.execute(
                        f"INSERT INTO {orders} (id, status) VALUES (1, 'created') "
                        "ON CONFLICT (id) DO NOTHING"
                    )
                conn.commit()
                last_err = None
                break
            except psycopg.Error as exc:
                if _sqlstate_of(exc) != SQLSTATE_READ_ONLY_TRANSACTION:
                    raise
                last_err = exc
                _rollback_quietly(conn)
            finally:
                _close_quietly(conn)
                try:
                    worker.done()
                except Exception:
                    pass

        if last_err is not None:
            raise last_err

    with psycopg.connect(harness.upstream_url, autocommit=True) as check:
        row = check.execute(
            f"SELECT status FROM {orders} WHERE id = 1"
        ).fetchone()
    if row is None or row[0] != "created":
        raise InvariantError(
            f"failover readonly violated invariant: expected created order, got {row}"
        )


_RUNNERS = {
    "01-lost-update": _run_lost_update,
    "02-write-skew": _run_write_skew,
    "03-ambiguous-commit": _run_ambiguous_commit,
    "04-timeout-recovery": _run_timeout_recovery,
    "05-failover-readonly": _run_failover_readonly,
}


def run_scenario(scenario: str, mode: str, *, schema: str | None = None) -> None:
    """Execute one canonical scenario against the active ``pgsim`` harness environment."""
    if scenario not in _RUNNERS:
        raise ValueError(f"unknown scenario {scenario!r}")
    if mode not in MODES:
        raise ValueError(f"unknown mode {mode!r}")
    validated_schema = validate_schema_name(schema)
    psycopg = _import_psycopg()
    with Harness.from_env() as harness:
        _RUNNERS[scenario](harness, psycopg, mode, validated_schema)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning 0 on invariant pass and non-zero on failure."""
    args = parse_args(argv)
    schema = os.environ.get("PGSIM_EXAMPLE_SCHEMA")
    try:
        run_scenario(args.scenario, args.mode, schema=schema)
    except Exception as exc:
        print(f"{args.scenario} ({args.mode}) failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
