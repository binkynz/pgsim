#!/usr/bin/env python3
"""Reusable CLI integration test harness built on top of ``sdks/python/pgsim``."""

from __future__ import annotations

import argparse
import os
import socket
import struct
import sys
import threading
import time
from urllib.parse import urlparse

from pgsim import ControlRpcClient, Harness, Worker
from pgsim.protocol import HostPort


def _read_exact(sock: socket.socket, n: int) -> bytes:
    buf = bytearray()
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise EOFError("unexpected EOF from proxy")
        buf.extend(chunk)
    return bytes(buf)


def _pg_startup(sock: socket.socket, user: str, db: str, app_name: str) -> None:
    params = (
        f"user\x00{user}\x00database\x00{db}\x00"
        f"application_name\x00{app_name}\x00\x00"
    ).encode("utf-8")
    body = struct.pack("!I", 196608) + params
    sock.sendall(struct.pack("!I", len(body) + 4) + body)
    while True:
        tag = _read_exact(sock, 1)
        length = struct.unpack("!I", _read_exact(sock, 4))[0]
        payload = _read_exact(sock, length - 4)
        if tag == b"Z":
            return
        if tag == b"E":
            raise RuntimeError(f"startup error: {payload!r}")


def _pg_query(sock: socket.socket, sql: str) -> None:
    body = sql.encode("utf-8") + b"\x00"
    sock.sendall(b"Q" + struct.pack("!I", len(body) + 4) + body)
    while True:
        tag = _read_exact(sock, 1)
        length = struct.unpack("!I", _read_exact(sock, 4))[0]
        payload = _read_exact(sock, length - 4)
        if tag == b"Z":
            return
        if tag == b"E":
            raise RuntimeError(f"query error on {sql}: {payload!r}")


def _pg_close(sock: socket.socket) -> None:
    try:
        sock.sendall(b"X" + struct.pack("!I", 4))
    except OSError:
        pass
    sock.close()


def _parse_pg_endpoint(url: str) -> tuple[str, int, str, str]:
    parsed = urlparse(url)
    host = parsed.hostname or "127.0.0.1"
    port = parsed.port or 5432
    user = parsed.username or "postgres"
    db = parsed.path.lstrip("/") or "postgres"
    return host, port, user, db


def _open_pg_worker(url: str, app_name: str) -> socket.socket:
    host, port, user, db = _parse_pg_endpoint(url)
    sock = socket.create_connection((host, port), timeout=10)
    _pg_startup(sock, user, db, app_name)
    return sock


def _mode_insert_tx(table: str) -> None:
    with Harness.from_env() as harness:
        candidates = (
            sorted(harness.active_workers)
            if harness.active_workers is not None
            else [1]
        )

        def _run(worker: Worker) -> None:
            if worker.id != 1:
                return
            pg = _open_pg_worker(harness.proxy_url, worker.application_name)
            try:
                for stmt in ("BEGIN", f"INSERT INTO {table} (id) VALUES (1)", "COMMIT"):
                    _pg_query(pg, stmt)
            finally:
                _pg_close(pg)

        harness.run_workers({wid: _run for wid in candidates})


def _mode_choice_diverge() -> None:
    with ControlRpcClient.from_addr(os.environ["PGSIM_RPC_ADDR"], timeout=10) as rpc:
        worker = Worker(1, rpc)
        c0 = worker.any_range(0, 2)
        d1 = 4 if c0 == 1 else 2
        c1 = worker.any_range(0, d1)
        if c0 == 1 and c1 == 3:
            sys.stderr.write("target failure reproduced\n")
            sys.exit(1)


def _mode_explore_choice_bug() -> None:
    with Harness.from_env(timeout=10) as harness:
        def _run(worker: Worker) -> None:
            c0 = worker.any_range(0, 2)
            c1 = worker.any_range(0, 2)
            if c0 == 1 and c1 == 1:
                raise RuntimeError("hidden branch (1, 1) failed")

        harness.run_workers({1: _run})


def _mode_explore_pass() -> None:
    with Harness.from_env(timeout=10) as harness:
        harness.run_workers({1: lambda worker: worker.any_range(0, 2)})


def _mode_fuzz_proxy(sql_mode: str, table: str) -> None:
    with Harness.from_env(timeout=10) as harness:
        def _run(worker: Worker) -> None:
            worker.any_range(0, 2)
            pg = _open_pg_worker(harness.proxy_url, worker.application_name)
            try:
                if sql_mode == "write":
                    for stmt in ("BEGIN", f"INSERT INTO {table} (id) VALUES (1)", "COMMIT"):
                        _pg_query(pg, stmt)
                else:
                    _pg_query(pg, "SELECT 1")
            finally:
                _pg_close(pg)

        harness.run_workers({1: _run})


def _mode_fuzz_choice_diverged() -> None:
    with Harness.from_env(timeout=10) as harness:
        def _run(worker: Worker) -> None:
            worker.any_range(0, 2)
            second_domain = 1 if harness.run_index >= 4 else 2
            worker.any_range(0, second_domain)

        harness.run_workers({1: _run})


def _mode_dpor_sql(variant: str) -> None:
    run_index = os.environ["PGSIM_RUN_INDEX"]
    proxy_url = os.environ["PGSIM_PROXY_URL"]
    direct_url = os.environ["PGSIM_UPSTREAM_URL"]
    rpc_addr = os.environ["PGSIM_RPC_ADDR"]

    if variant == "disjoint":
        w1_table, w2_table = "cli_dpor_a", "cli_dpor_b"
    elif variant == "conflict":
        w1_table, w2_table = "cli_dpor_a", "cli_dpor_a"
    else:
        w1_table = "cli_dpor_a"
        w2_table = "cli_dpor_a" if run_index == "0" else "cli_dpor_b"

    gate = _open_pg_worker(direct_url, "pgsim:999")
    _pg_query(gate, "BEGIN; SELECT id FROM cli_dpor_gate WHERE id = 1 FOR UPDATE;")

    errors: list[str] = []
    c1a_waiting = threading.Event()
    direct_host, direct_port, direct_user, direct_db = _parse_pg_endpoint(direct_url)
    proxy_endpoint = HostPort.parse(os.environ["PGSIM_PROXY_ADDR"])

    def _run_w1() -> None:
        c1a = c1b = None
        try:
            with ControlRpcClient.from_addr(rpc_addr, timeout=10) as rpc:
                w1 = Worker(1, rpc, proxy_endpoint=proxy_endpoint)
                w1.register()
                c1a = _open_pg_worker(proxy_url, w1.application_name)
                c1b = _open_pg_worker(proxy_url, w1.application_name)

                def _hold_c1a() -> None:
                    try:
                        _pg_query(
                            c1a,
                            "BEGIN; SELECT id FROM cli_dpor_a WHERE id = 1; "
                            "UPDATE cli_dpor_gate SET v = 1 WHERE id = 1;",
                        )
                    except Exception as exc:
                        errors.append(f"c1a: {exc}")

                th_a = threading.Thread(target=_hold_c1a)
                th_a.start()

                probe = socket.create_connection((direct_host, direct_port), timeout=10)
                _pg_startup(probe, direct_user, direct_db, "pgsim:998")
                deadline = time.monotonic() + 5.0
                while time.monotonic() < deadline:
                    body = (
                        b"SELECT 1 FROM pg_stat_activity "
                        b"WHERE application_name = 'pgsim:1' AND state = 'active' "
                        b"AND wait_event_type = 'Lock'\x00"
                    )
                    probe.sendall(b"Q" + struct.pack("!I", len(body) + 4) + body)
                    got_row = False
                    while True:
                        tag = _read_exact(probe, 1)
                        length = struct.unpack("!I", _read_exact(probe, 4))[0]
                        _read_exact(probe, length - 4)
                        if tag == b"D":
                            got_row = True
                        elif tag == b"Z":
                            break
                    if got_row:
                        break
                    time.sleep(0.005)
                _pg_close(probe)
                c1a_waiting.set()

                def _run_c1b() -> None:
                    try:
                        _pg_query(c1b, f"BEGIN; UPDATE {w1_table} SET v = 1 WHERE id = 1;")
                    except Exception as exc:
                        errors.append(f"c1b: {exc}")

                th_b = threading.Thread(target=_run_c1b)
                th_b.start()

                # Allow both c1b (worker 1) and c2 (worker 2) to enter the broker queue
                # before releasing the gate row lock.
                time.sleep(0.25)
                _pg_query(gate, "COMMIT;")
                _pg_close(gate)

                th_b.join(timeout=10.0)
                th_a.join(timeout=10.0)
                _pg_query(c1b, "COMMIT;")
                _pg_query(c1a, "COMMIT;")
                w1.done()
        except Exception as exc:
            errors.append(f"w1: {exc}")
        finally:
            if c1b is not None:
                _pg_close(c1b)
            if c1a is not None:
                _pg_close(c1a)

    def _run_w2() -> None:
        c2 = None
        try:
            with ControlRpcClient.from_addr(rpc_addr, timeout=10) as rpc:
                w2 = Worker(2, rpc, proxy_endpoint=proxy_endpoint)
                w2.register()
                c2 = _open_pg_worker(proxy_url, w2.application_name)
                c1a_waiting.wait(timeout=5.0)
                _pg_query(c2, f"BEGIN; UPDATE {w2_table} SET v = 2 WHERE id = 1;")
                _pg_query(c2, "COMMIT;")
                w2.done()
        except Exception as exc:
            errors.append(f"w2: {exc}")
        finally:
            if c2 is not None:
                _pg_close(c2)

    t1 = threading.Thread(target=_run_w1)
    t2 = threading.Thread(target=_run_w2)
    t1.start()
    t2.start()
    t1.join(timeout=15.0)
    t2.join(timeout=15.0)
    if errors:
        sys.stderr.write("; ".join(errors) + "\n")
        sys.exit(1)


def _mode_check_env(expected_phase: str | None) -> None:
    if expected_phase is not None:
        actual = os.environ.get("PGSIM_PHASE")
        if actual != expected_phase:
            sys.stderr.write(f"expected PGSIM_PHASE={expected_phase!r}, got {actual!r}\n")
            sys.exit(1)
    if "PGSIM_WORKERS" in os.environ:
        sys.stderr.write(f"stale PGSIM_WORKERS leaked: {os.environ['PGSIM_WORKERS']!r}\n")
        sys.exit(1)


def _mode_shutdown_and_sleep() -> None:
    with ControlRpcClient.from_addr(os.environ["PGSIM_RPC_ADDR"], timeout=10) as rpc:
        rpc.shutdown()
    time.sleep(30)


def _mode_hold_backend_and_sleep(pid_file: str) -> None:
    pg = _open_pg_worker(os.environ["PGSIM_PROXY_URL"], "pgsim:1")
    try:
        with open(pid_file, "w", encoding="utf-8") as fh:
            fh.write(str(os.getpid()))
            fh.flush()
        time.sleep(30)
    finally:
        _pg_close(pg)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--mode", required=True)
    parser.add_argument("--table", default="")
    parser.add_argument("--sql-mode", default="select")
    parser.add_argument("--sql-variant", default="disjoint")
    parser.add_argument("--expected-phase", default=None)
    parser.add_argument("--pid-file", default="")
    args = parser.parse_args()

    try:
        mode = args.mode
        if mode == "insert_tx":
            _mode_insert_tx(args.table)
        elif mode == "choice_diverge":
            _mode_choice_diverge()
        elif mode == "explore_choice_bug":
            _mode_explore_choice_bug()
        elif mode == "explore_pass":
            _mode_explore_pass()
        elif mode == "fuzz_proxy":
            _mode_fuzz_proxy(args.sql_mode, args.table)
        elif mode == "fuzz_choice_diverged":
            _mode_fuzz_choice_diverged()
        elif mode == "dpor_sql":
            _mode_dpor_sql(args.sql_variant)
        elif mode == "check_env":
            _mode_check_env(args.expected_phase)
        elif mode == "baseline_fail":
            sys.stdout.write("out marker\n")
            sys.stderr.write("boom line 1\nboom line 2\n")
            sys.exit(1)
        elif mode == "stderr_multiline_fail":
            sys.stderr.write("line1\nline2\r\nline3\n")
            sys.exit(1)
        elif mode == "shutdown_and_sleep":
            _mode_shutdown_and_sleep()
        elif mode == "hold_backend_and_sleep":
            _mode_hold_backend_and_sleep(args.pid_file)
        elif mode == "noop":
            return
        else:
            sys.stderr.write(f"unknown fixture mode: {mode}\n")
            sys.exit(2)
    except SystemExit:
        raise
    except Exception as exc:
        sys.stderr.write(f"{exc}\n")
        sys.exit(1)


if __name__ == "__main__":
    main()
