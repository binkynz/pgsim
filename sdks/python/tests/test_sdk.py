"""Unit and optional live integration tests for the zero-dependency Python SDK."""

from __future__ import annotations

import asyncio
import importlib
import json
import os
import socket
import sys
import tempfile
import threading
import time
import types
import unittest
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any
from unittest.mock import patch

SDK_ROOT = Path(__file__).resolve().parents[1]
REPO_ROOT = SDK_ROOT.parents[1]
VECTORS_DIR = REPO_ROOT / "spec" / "vectors"
if str(SDK_ROOT) not in sys.path:
    sys.path.insert(0, str(SDK_ROOT))

from pgsim import (  # noqa: E402
    ActiveWorkers,
    AsyncControlRpcClient,
    AsyncHarness,
    AsyncProxySidecar,
    AsyncWorker,
    CheckpointLabel,
    CheckpointRequest,
    ChoiceDomain,
    ChoiceResponse,
    ChooseRequest,
    CompletedEvent,
    ControlRpcClient,
    ControlRpcError,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_RPC_TIMEOUT_SECONDS,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    DoneRequest,
    ErrorEvent,
    ErrorResponse,
    ExploreResult,
    Harness,
    HarnessEnv,
    HelloRequest,
    HelloResponse,
    HostPort,
    MAX_CHECKPOINT_LABEL_BYTES,
    MAX_WORKER_ID,
    OkResponse,
    PROTOCOL_VERSION,
    ParkedRequest,
    PostgresEndpoint,
    ProtocolMismatchError,
    ProxySidecar,
    ReadyEvent,
    RegisterRequest,
    RpcRequest,
    ShutdownRequest,
    SidecarConfig,
    SidecarProtocolError,
    SidecarStartupError,
    SidecarStateError,
    StatusRequest,
    StatusResponse,
    SweepResult,
    UnparkedRequest,
    Worker,
    WorkerId,
    decode_response_line,
    encode_request_line,
    expect_choice,
    expect_hello,
    expect_ok,
    expect_status,
    explore,
    parse_active_workers,
    parse_host_port,
    parse_sidecar_event_line,
    resolve_binary,
    rewrite_endpoint_with_app_name,
    sweep,
    validate_checkpoint_label,
)
from pgsim import pytest_helpers  # noqa: E402


class _MockRpcServer:
    """Loopback NDJSON mock implementing the crates/pgsim-proxy/src/rpc.rs protocol."""

    def __init__(self, handler: Callable[[dict[str, Any]], dict[str, Any] | None]) -> None:
        self._handler = handler
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(4)
        self.host, self.port = self._sock.getsockname()
        self.addr = f"{self.host}:{self.port}"
        self.requests: list[dict[str, Any]] = []
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def __enter__(self) -> _MockRpcServer:
        self._thread.start()
        return self

    def __exit__(self, exc_type: Any, exc: Any, tb: Any) -> None:
        self._stop.set()
        try:
            with socket.create_connection((self.host, self.port), timeout=0.5):
                pass
        except OSError:
            pass
        self._sock.close()
        self._thread.join(timeout=2.0)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
            except OSError:
                break
            if self._stop.is_set():
                conn.close()
                break
            with conn:
                rfile = conn.makefile("rb")
                while True:
                    raw = rfile.readline()
                    if not raw:
                        break
                    req = json.loads(raw.decode("utf-8"))
                    self.requests.append(req)
                    resp = self._handler(req)
                    if resp is None:
                        continue
                    try:
                        conn.sendall((json.dumps(resp) + "\n").encode("utf-8"))
                    except OSError:
                        break
                    if req.get("op") == "shutdown":
                        break


class _FakeTransport(asyncio.Transport):
    def __init__(self) -> None:
        super().__init__()
        self.aborted = False
        self.closed = False

    def is_closing(self) -> bool:
        return self.closed or self.aborted

    def abort(self) -> None:
        self.aborted = True


class _HangingStreamWriter:
    def __init__(self, fake_transport: _FakeTransport) -> None:
        self._transport = fake_transport
        self._closed = False

    @property
    def transport(self) -> asyncio.BaseTransport:
        return self._transport

    def write(self, _data: bytes) -> None:
        pass

    async def drain(self) -> None:
        pass

    def close(self) -> None:
        self._closed = True
        self._transport.closed = True

    async def wait_closed(self) -> None:
        await asyncio.sleep(10.0)


def _write_script(test: unittest.TestCase, body: str, name: str = "fake_pgsim.sh") -> Path:
    tmpdir = tempfile.TemporaryDirectory()
    test.addCleanup(tmpdir.cleanup)
    script = Path(tmpdir.name) / name
    script.write_text("#!/bin/sh\n" + body, encoding="utf-8")
    script.chmod(0o755)
    return script


class ValueTypeTests(unittest.TestCase):
    def test_worker_id_rejects_bool_and_invalid_strings(self) -> None:
        self.assertEqual(WorkerId.parse(0).value, 0)
        self.assertEqual(WorkerId.parse("42").application_name, "pgsim:42")
        self.assertEqual(WorkerId.parse(str(MAX_WORKER_ID)).value, MAX_WORKER_ID)

        for bad in (True, False, -1, MAX_WORKER_ID + 1, "", " 1", "1 ", "+1", "-1", "1_0", "1a"):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    WorkerId.parse(bad)
        with self.assertRaises(ValueError):
            WorkerId(True)
        with self.assertRaises(ValueError):
            WorkerId(False)

    def test_choice_domain_rejects_bool_and_invalid_ranges(self) -> None:
        self.assertEqual(ChoiceDomain.parse(3).length, 3)
        start, domain = ChoiceDomain.from_range(10, 14)
        self.assertEqual((start, domain), (10, ChoiceDomain(4)))

        for bad in (True, False, 0, -2):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    ChoiceDomain.parse(bad)

        for bad_range in ((True, 3), (1, False), (5, 5), (7, 2)):
            with self.subTest(bad_range=bad_range):
                with self.assertRaises(ValueError):
                    ChoiceDomain.from_range(*bad_range)

    def test_checkpoint_label_raises_value_error_consistently(self) -> None:
        self.assertEqual(CheckpointLabel.parse("ok_label").value, "ok_label")
        for bad in ("", "a\nb", "a\x00b", "a\x7fb", "x" * (MAX_CHECKPOINT_LABEL_BYTES + 1)):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    CheckpointLabel.parse(bad)
        with self.assertRaises(ValueError):
            CheckpointLabel.parse(123)  # type: ignore[arg-type]

    def test_host_port_and_postgres_endpoint(self) -> None:
        hp = HostPort.parse("[::1]:6433")
        self.assertEqual(hp.host, "::1")
        self.assertEqual(hp.port, 6433)
        self.assertEqual(hp.format_authority(), "[::1]:6433")

        self.assertEqual(HostPort("[::1]", 6432).host, "::1")
        for bad_port in (True, False, 0, 65536):
            with self.subTest(bad_port=bad_port):
                with self.assertRaises(ValueError):
                    HostPort("127.0.0.1", bad_port)
        for bad_host in ("", "[]", "[::1", "::1]"):
            with self.subTest(bad_host=bad_host):
                with self.assertRaises(ValueError):
                    HostPort(bad_host, 5432)

        ep = PostgresEndpoint.parse("postgresql://alice:pw@[::1]/app?sslmode=disable#frag")
        self.assertEqual(ep.scheme, "postgresql")
        self.assertEqual(ep.userinfo, "alice:pw")
        self.assertEqual(ep.endpoint, HostPort("::1", 5432))
        self.assertEqual(ep.path, "/app")
        self.assertEqual(ep.query_params, ("sslmode=disable",))
        self.assertEqual(ep.fragment, "frag")
        rewritten = ep.with_target(HostPort("127.0.0.1", 6432), "pgsim:9")
        self.assertEqual(
            rewritten.to_url(),
            "postgresql://alice:pw@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:9#frag",
        )

    def test_active_workers_and_harness_env(self) -> None:
        all_w = ActiveWorkers.parse(None)
        self.assertTrue(all_w.is_all)
        self.assertTrue(all_w.includes(WorkerId(99)))

        sub = ActiveWorkers.parse("1, 3")
        self.assertFalse(sub.is_all)
        self.assertTrue(sub.includes(WorkerId(1)))
        self.assertFalse(sub.includes(WorkerId(2)))

        env = HarnessEnv.from_mapping(
            {
                "PGSIM_RPC_ADDR": "127.0.0.1:9000",
                "PGSIM_PROXY_ADDR": "[::1]:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
                "PGSIM_RUN_INDEX": "4",
                "PGSIM_PHASE": "shrink",
                "PGSIM_WORKERS": "2, 5",
            }
        )
        self.assertEqual(env.rpc_addr, HostPort("127.0.0.1", 9000))
        self.assertEqual(env.proxy_addr, HostPort("::1", 6432))
        self.assertEqual(env.proxy_url, env.upstream_url)
        self.assertEqual(env.run_index, 4)
        self.assertEqual(env.phase, "shrink")
        self.assertTrue(env.active_workers.includes(WorkerId(2)))
        self.assertFalse(env.active_workers.includes(WorkerId(3)))

    def test_sidecar_config_validation_and_build_command(self) -> None:
        cfg = SidecarConfig.create(
            "postgres://postgres@127.0.0.1:5432/db",
            binary="/usr/bin/pgsim",
            seed=7,
            reset_sql="TRUNCATE items;",
        )
        cmd = cfg.build_command()
        self.assertIn("--reset-sql", cmd)
        self.assertIn("TRUNCATE items;", cmd)

        replay_cfg = SidecarConfig.create(
            "postgres://postgres@127.0.0.1:5432/db",
            binary="/usr/bin/pgsim",
            replay_trace="/tmp/fail.trace",
            reset_sql="TRUNCATE items;",
            divergence="fallback",
        )
        rcmd = replay_cfg.build_command()
        self.assertEqual(rcmd[:3], ("/usr/bin/pgsim", "replay", "/tmp/fail.trace"))
        self.assertIn("--divergence", rcmd)
        self.assertIn("fallback", rcmd)

        with patch.dict(os.environ, {"PGSIM_BIN": ""}):
            with self.assertRaises(ValueError):
                SidecarConfig.create("postgres://postgres@127.0.0.1:5432/db")

        with self.assertRaises(ValueError):
            SidecarConfig.create(
                "postgres://postgres@127.0.0.1:5432/db",
                binary="/usr/bin/pgsim",
                startup_timeout=0,
            )
        with self.assertRaises(ValueError):
            SidecarConfig.create(
                "postgres://postgres@127.0.0.1:5432/db",
                binary="/usr/bin/pgsim",
                shutdown_timeout=True,
            )
        with self.assertRaises(ValueError):
            SidecarConfig.create(
                "postgres://postgres@127.0.0.1:5432/db",
                binary="/usr/bin/pgsim",
                fault_policy="invalid",  # type: ignore[arg-type]
            )
        with self.assertRaises(ValueError):
            SidecarConfig.create(
                "postgres://postgres@127.0.0.1:5432/db",
                binary="/usr/bin/pgsim",
                divergence="invalid",  # type: ignore[arg-type]
            )


class UrlRewriteTests(unittest.TestCase):
    def test_ipv4_userinfo_encoded_password_and_query_preservation(self) -> None:
        raw = "postgres://alice:p%40ss%3Aword@127.0.0.1:5439/app?sslmode=disable&connect_timeout=5"
        rewritten = rewrite_endpoint_with_app_name(raw, "127.0.0.1", 6432, "pgsim:7")
        self.assertEqual(
            rewritten,
            "postgres://alice:p%40ss%3Aword@127.0.0.1:6432/app"
            "?sslmode=disable&connect_timeout=5&application_name=pgsim:7",
        )

    def test_ipv6_source_and_target_brackets(self) -> None:
        raw = "postgresql://postgres@[::1]/postgres?sslmode=disable"
        rewritten = rewrite_endpoint_with_app_name(raw, "::1", 6433, "pgsim:2")
        self.assertEqual(
            rewritten,
            "postgresql://postgres@[::1]:6433/postgres?sslmode=disable&application_name=pgsim:2",
        )

    def test_replaces_existing_application_name(self) -> None:
        raw = (
            "postgres://postgres@localhost:5432/db"
            "?application_name=old&sslmode=disable&application_name=dup"
        )
        rewritten = rewrite_endpoint_with_app_name(raw, "127.0.0.1", 7000, "pgsim:3")
        self.assertEqual(
            rewritten,
            "postgres://postgres@127.0.0.1:7000/db?sslmode=disable&application_name=pgsim:3",
        )

    def test_preserves_fragment_with_and_without_query(self) -> None:
        self.assertEqual(
            rewrite_endpoint_with_app_name(
                "postgres://postgres@127.0.0.1:5432/db#frag",
                "127.0.0.1",
                6432,
                "pgsim:1",
            ),
            "postgres://postgres@127.0.0.1:6432/db?application_name=pgsim:1#frag",
        )
        self.assertEqual(
            rewrite_endpoint_with_app_name(
                "postgres://postgres@127.0.0.1:5432/db?sslmode=disable&application_name=old#frag",
                "127.0.0.1",
                6432,
                "pgsim:1",
            ),
            "postgres://postgres@127.0.0.1:6432/db?sslmode=disable&application_name=pgsim:1#frag",
        )

    def test_app_name_percent_encoding_consistency(self) -> None:
        self.assertEqual(
            rewrite_endpoint_with_app_name(
                "postgres://postgres@127.0.0.1:5432/db",
                "127.0.0.1",
                6432,
                "a b:c~d-e_f.g!h'i(j)k*l",
            ),
            "postgres://postgres@127.0.0.1:6432/db"
            "?application_name=a%20b:c~d-e_f.g%21h%27i%28j%29k%2Al",
        )

    def test_rejects_invalid_scheme_and_malformed_urls(self) -> None:
        for bad in (
            "http://127.0.0.1:5432/db",
            "postgres://2001:db8::1/db",
            "postgres://[::1/db",
            "postgres://127.0.0.1:99999/db",
            "postgres:///db",
        ):
            with self.assertRaises(ValueError, msg=bad):
                rewrite_endpoint_with_app_name(bad, "127.0.0.1", 6432, "pgsim:1")

    def test_parse_host_port(self) -> None:
        self.assertEqual(parse_host_port("127.0.0.1:6432"), ("127.0.0.1", 6432))
        self.assertEqual(parse_host_port("[::1]:6433"), ("::1", 6433))
        with self.assertRaises(ValueError):
            parse_host_port("127.0.0.1")


class RpcAndWorkerTests(unittest.TestCase):
    def test_rpc_roundtrip_all_ops_and_immutable_status(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            op = req["op"]
            if op == "choose":
                if req["domain_len"] == 99:
                    return {"status": "error", "message": "simulated failure"}
                return {"status": "choice", "value": req["domain_len"] - 1}
            if op == "status":
                return {"status": "status", "workers": {"1": "runnable", "2": "done"}, "step": 14}
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                rpc.register(1)
                rpc.parked(1)
                rpc.unparked(1)
                self.assertEqual(rpc.choose(1, 3), 2)
                status = rpc.status()
                self.assertEqual(
                    status,
                    StatusResponse(
                        workers={WorkerId(1): "runnable", WorkerId(2): "done"},
                        step=14,
                    ),
                )
                with self.assertRaises(TypeError):
                    status.workers[WorkerId(3)] = "done"  # type: ignore[index]
                with self.assertRaises(ControlRpcError) as ctx:
                    rpc.choose(1, 99)
                self.assertEqual(ctx.exception.status_code, "error")
                self.assertIn("simulated failure", str(ctx.exception))
                rpc.done(1)
                rpc.shutdown()

        self.assertEqual(
            [r["op"] for r in server.requests],
            ["register", "parked", "unparked", "choose", "status", "choose", "done", "shutdown"],
        )

    def test_rpc_init_validation_sync_and_async(self) -> None:
        for bad_max in (0, -1, True, False):
            with self.subTest(bad_max=bad_max):
                with self.assertRaises(ValueError):
                    ControlRpcClient("127.0.0.1", 1, max_line_bytes=bad_max)
                with self.assertRaises(ValueError):
                    decode_response_line(b'{"status":"ok"}\n', bad_max)

        async def check_async_init() -> None:
            reader = asyncio.StreamReader()
            writer: Any = _HangingStreamWriter(_FakeTransport())
            for bad_max in (0, -1, True, False):
                with self.assertRaises(ValueError):
                    AsyncControlRpcClient(reader, writer, max_line_bytes=bad_max)
            for bad_timeout in (0, -1.0, True, False, float("nan"), float("inf")):
                with self.assertRaises(ValueError):
                    AsyncControlRpcClient(reader, writer, timeout=bad_timeout)

        asyncio.run(check_async_init())

    def test_rpc_closes_connection_on_timeout_and_bad_worker_id(self) -> None:
        calls = 0

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            nonlocal calls
            calls += 1
            if calls == 1:
                time.sleep(0.15)
                return {"status": "choice", "value": 0}
            return {"status": "choice", "value": 3}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr, timeout=0.04) as rpc:
                with self.assertRaises(ControlRpcError):
                    rpc.choose(1, 2)
                time.sleep(0.2)
                with self.assertRaises(ControlRpcError) as ctx:
                    rpc.choose(1, 5)
                self.assertIn("closed", str(ctx.exception))

        for bad_key in ("-1", "+1", "1_0", " 1 ", "01", "00", str(0xFFFF_FFFF + 1)):
            with _MockRpcServer(
                lambda _req, k=bad_key: {"status": "status", "workers": {k: "runnable"}, "step": 0}
            ) as server:
                with ControlRpcClient.from_addr(server.addr) as rpc:
                    with self.assertRaises(ControlRpcError, msg=bad_key):
                        rpc.status()

    def test_rpc_closes_connection_on_oversized_line(self) -> None:
        with _MockRpcServer(
            lambda _req: {"status": "error", "message": "x" * 200}
        ) as server:
            with ControlRpcClient.from_addr(server.addr, max_line_bytes=32) as rpc:
                with self.assertRaises(ControlRpcError):
                    rpc.status()
                with self.assertRaises(ControlRpcError) as ctx:
                    rpc.status()
                self.assertIn("closed", str(ctx.exception))

    def test_worker_helpers_and_validation(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] == "choose":
                return {"status": "choice", "value": 1 if req["domain_len"] > 1 else 0}
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                worker = Worker(5, rpc, proxy_addr="127.0.0.1:6432")
                self.assertEqual(worker.id, 5)
                self.assertEqual(worker.worker_id, WorkerId(5))
                self.assertEqual(worker.proxy_endpoint, HostPort("127.0.0.1", 6432))
                self.assertEqual(worker.application_name, "pgsim:5")
                self.assertEqual(
                    worker.connection_url("postgres://postgres@127.0.0.1:5432/app?sslmode=disable"),
                    "postgres://postgres@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:5",
                )
                worker.register()
                worker.parked()
                worker.unparked()
                self.assertEqual(worker.any_range(10, 13), 11)
                self.assertEqual(worker.any_choice(["alpha", "beta", "gamma"]), "beta")
                with self.assertRaises(ValueError):
                    worker.any_range(5, 5)
                with self.assertRaises(ValueError):
                    worker.any_range(7, 2)
                with self.assertRaises(ValueError):
                    worker.any_choice([])
                worker.done()

    def test_rpc_multithreaded_send_and_error_close_are_serialized(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] == "choose":
                wid = req["worker"]
                return {"status": "choice", "value": wid % req["domain_len"]}
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                barrier = threading.Barrier(8)
                errors: list[BaseException] = []

                def run_worker(wid: int) -> None:
                    try:
                        barrier.wait()
                        for _ in range(25):
                            got = rpc.choose(wid, 100)
                            self.assertEqual(got, wid % 100)
                            rpc.set_timeout(5.0)
                    except BaseException as exc:  # noqa: BLE001
                        errors.append(exc)

                threads = [threading.Thread(target=run_worker, args=(i,)) for i in range(8)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=5.0)
                    self.assertFalse(t.is_alive())
                self.assertEqual(errors, [])

        def fail_handler(_req: dict[str, Any]) -> dict[str, Any] | None:
            return None

        with _MockRpcServer(fail_handler) as server:
            with ControlRpcClient.from_addr(server.addr, timeout=0.05) as rpc:
                barrier = threading.Barrier(4)
                caught: list[ControlRpcError] = []
                caught_lock = threading.Lock()

                def hit_timeout() -> None:
                    barrier.wait()
                    try:
                        rpc.status()
                    except ControlRpcError as exc:
                        with caught_lock:
                            caught.append(exc)

                threads = [threading.Thread(target=hit_timeout) for _ in range(4)]
                for t in threads:
                    t.start()
                for t in threads:
                    t.join(timeout=2.0)
                    self.assertFalse(t.is_alive())
                self.assertEqual(len(caught), 4)


class SidecarLifecycleAndProtocolTests(unittest.TestCase):
    def test_startup_timeout_skips_shutdown_timeout(self) -> None:
        script = _write_script(self, "exec sleep 10\n")
        start = time.monotonic()
        sidecar = ProxySidecar(
            "postgres://postgres@127.0.0.1:5432/db",
            binary=str(script),
            startup_timeout=0.2,
            shutdown_timeout=3.0,
        )
        with self.assertRaises(TimeoutError):
            sidecar.start()
        elapsed = time.monotonic() - start
        self.assertLess(elapsed, 1.5)
        with self.assertRaises(SidecarStateError):
            sidecar.start()

    def test_restart_closed_sidecar_raises_state_error(self) -> None:
        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{server.addr}\"}}\\n'\n"
                "exec sleep 5\n",
            )
            sidecar = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            )
            sidecar.start()
            sidecar.close()
            with self.assertRaises(SidecarStateError):
                sidecar.start()

            async def check_async_closed() -> None:
                async_sidecar = await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=1.0,
                )
                await async_sidecar.close()
                with self.assertRaises(SidecarStateError):
                    _ = async_sidecar.ready_event
                with self.assertRaises(SidecarStateError):
                    await async_sidecar.worker(1)

            asyncio.run(check_async_closed())

    def test_close_bounds_shutdown_rpc_timeout(self) -> None:
        listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        listener.bind(("127.0.0.1", 0))
        listener.listen(1)
        addr = f"127.0.0.1:{listener.getsockname()[1]}"
        accepted: list[socket.socket] = []

        def accept_and_hang() -> None:
            try:
                conn, _ = listener.accept()
                accepted.append(conn)
                while conn.recv(1024):
                    pass
            except OSError:
                pass

        thread = threading.Thread(target=accept_and_hang, daemon=True)
        thread.start()
        try:
            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{addr}\"}}\\n'\n"
                "exec sleep 30\n",
            )
            sidecar = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=0.15,
            )
            sidecar.start()
            start = time.monotonic()
            sidecar.close()
            elapsed = time.monotonic() - start
            self.assertLess(elapsed, 2.0)
        finally:
            for conn in accepted:
                conn.close()
            listener.close()
            thread.join(timeout=1.0)

    def test_malformed_json_and_non_object_fail_fast(self) -> None:
        for line in ("not-json", "123", "[]", "null", "{}", '{"event": 42}'):
            with self.subTest(line=line):
                script = _write_script(self, f"printf '%s\\n' '{line}'\nexec sleep 10\n")
                start = time.monotonic()
                sidecar = ProxySidecar(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=3.0,
                )
                with self.assertRaises(SidecarProtocolError):
                    sidecar.start()
                elapsed = time.monotonic() - start
                self.assertLess(elapsed, 1.5)
                with self.assertRaises(SidecarStateError):
                    sidecar.start()

    def test_error_event_surfaced_promptly_sync_and_async(self) -> None:
        err_line = json.dumps(
            {
                "schema_version": 1,
                "event": "error",
                "error": {"code": "proxy_bind_failed", "message": "address already in use"},
            }
        )
        script = _write_script(self, f"printf '%s\\n' '{err_line}'\nexec sleep 10\n")

        start = time.monotonic()
        with self.assertRaises(SidecarStartupError) as sctx:
            ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=5.0,
            ).start()
        self.assertLess(time.monotonic() - start, 1.5)
        self.assertIn("address already in use", str(sctx.exception))
        self.assertIn("proxy_bind_failed", str(sctx.exception))

        async def run_async() -> None:
            t0 = time.monotonic()
            with self.assertRaises(SidecarStartupError) as actx:
                await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=5.0,
                )
            self.assertLess(time.monotonic() - t0, 1.5)
            self.assertIn("address already in use", str(actx.exception))

        asyncio.run(run_async())

    def test_completed_event_validation_and_immutability(self) -> None:
        valid = json.dumps(
            {
                "schema_version": 1,
                "event": "completed",
                "trace": {"nested": {"k": [1, 2, 3]}},
                "observed_sites": [{"worker": 1, "index": 0, "kind": "ExecutableQuery"}],
                "faults_fired": [],
                "deadlocks": [[1, 2]],
                "choices": [],
                "coverage_features": 5,
                "duration_ms": 99,
            }
        ).encode("utf-8") + b"\n"
        event = parse_sidecar_event_line(valid, DEFAULT_MAX_LINE_BYTES)
        self.assertIsInstance(event, CompletedEvent)
        assert isinstance(event, CompletedEvent)
        self.assertEqual(event.deadlocks, ((WorkerId(1), WorkerId(2)),))
        self.assertEqual(event.coverage_features, 5)
        self.assertEqual(event.duration_ms, 99)
        self.assertIsInstance(event.observed_sites, tuple)
        with self.assertRaises(TypeError):
            event.trace["mutated"] = True  # type: ignore[index]

        err_ev = parse_sidecar_event_line(
            json.dumps(
                {
                    "schema_version": 1,
                    "event": "error",
                    "error": {"code": "boom", "message": "failed"},
                }
            ).encode("utf-8")
            + b"\n",
            DEFAULT_MAX_LINE_BYTES,
        )
        self.assertEqual(err_ev, ErrorEvent(message="failed", code="boom"))

        bad_cases: list[dict[str, object]] = [
            {"event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": 0, "duration_ms": 0},
            {"event": "ready", "protocol_version": 1, "pgsim_version": "0.1.0-dev", "proxy_listen": "127.0.0.1:1", "rpc_listen": "127.0.0.1:2"},
            {"schema_version": 1, "event": "ready", "protocol_version": MAX_WORKER_ID + 1, "pgsim_version": "0.1.0-dev", "proxy_listen": "127.0.0.1:1", "rpc_listen": "127.0.0.1:2"},
            {"schema_version": 1, "event": "ready", "protocol_version": 1, "pgsim_version": "0.1.0-dev", "proxy_listen": "127.0.0.1:1", "rpc_listen": "127.0.0.1:2", "extra": True},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": "bad", "choices": [], "coverage_features": 0, "duration_ms": 0},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": [[True]], "choices": [], "coverage_features": 0, "duration_ms": 0},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": True, "duration_ms": 0},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": 0, "duration_ms": False},
            {"schema_version": 1, "event": "completed", "trace": [], "observed_sites": [], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": 0, "duration_ms": 0},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": ["bad"], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": 0, "duration_ms": 0},
            {"schema_version": 1, "event": "completed", "trace": {}, "observed_sites": [], "faults_fired": [], "deadlocks": [], "choices": [], "coverage_features": 0, "duration_ms": 0, "extra": 1},
            {"schema_version": 1, "event": "error", "error": {"code": "", "message": "x"}},
            {"schema_version": 1, "event": "error", "error": {"code": "x", "message": "y", "extra": 1}},
            {"schema_version": 1, "event": "error", "error": {"code": "x", "message": "y"}, "extra": 1},
        ]
        for payload in bad_cases:
            with self.subTest(payload=payload):
                with self.assertRaises(SidecarProtocolError):
                    parse_sidecar_event_line(
                        (json.dumps(payload) + "\n").encode("utf-8"),
                        DEFAULT_MAX_LINE_BYTES,
                    )

        # Invalid UTF-8 rejected instead of replacement characters.
        with self.assertRaises(SidecarProtocolError):
            parse_sidecar_event_line(b"\xff\xfe\n", DEFAULT_MAX_LINE_BYTES)

        # Exact-limit CRLF line accepted; 1 byte longer rejected.
        crlf_event = json.dumps(
            {
                "schema_version": 1,
                "event": "error",
                "error": {"code": "e", "message": "ok"},
            }
        ).encode("utf-8")
        self.assertEqual(
            parse_sidecar_event_line(crlf_event + b"\r\n", len(crlf_event)),
            ErrorEvent(message="ok", code="e"),
        )
        with self.assertRaises(SidecarProtocolError):
            parse_sidecar_event_line(crlf_event + b"\r\n", len(crlf_event) - 1)

        # Direct CompletedEvent construction recursively freezes mutable inputs.
        raw_trace: dict[str, Any] = {"nested": [{"k": 1}]}
        direct = CompletedEvent(
            trace=raw_trace,
            observed_sites=({"worker": 1},),  # type: ignore[arg-type]
            faults_fired=[],  # type: ignore[arg-type]
            deadlocks=[[WorkerId(1)]],  # type: ignore[arg-type]
            choices=[],  # type: ignore[arg-type]
            coverage_features=1,
            duration_ms=2,
        )
        raw_trace["nested"].append("mutated")
        self.assertEqual(len(direct.trace["nested"]), 1)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            direct.trace["x"] = 1  # type: ignore[index]
        self.assertIsInstance(direct.faults_fired, tuple)
        self.assertIsInstance(direct.deadlocks, tuple)

    def test_protocol_mismatch_error_on_sidecar_ready(self) -> None:
        script = _write_script(
            self,
            'printf \'{"schema_version":1,"event":"ready","protocol_version":99,"pgsim_version":"9.9.9","proxy_listen":"127.0.0.1:1","rpc_listen":"127.0.0.1:2"}\\n\'\n'
            "exec sleep 5\n",
        )
        with self.assertRaises(ProtocolMismatchError) as sctx:
            ProxySidecar("postgres://postgres@127.0.0.1:5432/db", binary=str(script)).start()
        self.assertEqual(sctx.exception.server_version, 99)
        self.assertEqual(sctx.exception.expected_version, PROTOCOL_VERSION)

        async def run_async() -> None:
            with self.assertRaises(ProtocolMismatchError) as actx:
                await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                )
            self.assertEqual(actx.exception.server_version, 99)
            self.assertEqual(actx.exception.expected_version, PROTOCOL_VERSION)

        asyncio.run(run_async())


class LiveSidecarTests(unittest.TestCase):
    def test_live_sidecar_and_optional_psycopg(self) -> None:
        pgsim_bin = os.environ.get("PGSIM_BIN")
        db_url = os.environ.get("PGSIM_TEST_DATABASE_URL")
        if not pgsim_bin or not db_url:
            self.skipTest("PGSIM_BIN and PGSIM_TEST_DATABASE_URL are required for live test")

        with ProxySidecar(db_url, binary=pgsim_bin, seed=77, reset_sql="SELECT 1;") as sidecar:
            hello = sidecar.rpc.hello()
            self.assertEqual(hello.protocol_version, PROTOCOL_VERSION)
            self.assertIn("checkpoint", hello.capabilities)
            worker = sidecar.worker(1)
            worker.checkpoint("after_register")
            self.assertEqual(worker.application_name, "pgsim:1")
            picked = worker.any_range(10, 15)
            self.assertGreaterEqual(picked, 10)
            self.assertLess(picked, 15)
            choice = worker.any_choice(["a", "b", "c"])
            self.assertIn(choice, ["a", "b", "c"])
            status = sidecar.rpc.status()
            self.assertIn(WorkerId(1), status.workers)

            try:
                psycopg = importlib.import_module("psycopg")
            except ImportError:
                psycopg = None

            if psycopg is not None:
                url = worker.connection_url(db_url)
                with psycopg.connect(url, autocommit=True) as conn:
                    with conn.cursor() as cur:
                        cur.execute("SELECT %s::int, current_setting('application_name')", (picked,))
                        row = cur.fetchone()
                        self.assertEqual(row, (picked, "pgsim:1"))

            worker.done()

        self.assertIsNotNone(sidecar.completed_event)


class SpecVectorsAndWave4CTests(unittest.TestCase):
    def test_url_rewrite_vectors(self) -> None:
        doc = json.loads((VECTORS_DIR / "url-rewrite.json").read_text(encoding="utf-8"))
        for case in doc["parse_host_port"]:
            with self.subTest(section="parse_host_port", name=case["name"]):
                if case["ok"]:
                    self.assertEqual(parse_host_port(case["addr"]), (case["host"], case["port"]))
                    hp = HostPort.parse(case["addr"])
                    self.assertEqual((hp.host, hp.port), (case["host"], case["port"]))
                else:
                    with self.assertRaises(ValueError):
                        parse_host_port(case["addr"])

        for case in doc["rewrite_endpoint"]:
            with self.subTest(section="rewrite_endpoint", name=case["name"]):
                if case["ok"]:
                    got = rewrite_endpoint_with_app_name(
                        case["url"], case["host"], case["port"], case["app_name"]
                    )
                    self.assertEqual(got, case["expected"])
                else:
                    with self.assertRaises(ValueError):
                        rewrite_endpoint_with_app_name(
                            case["url"], case["host"], case["port"], case["app_name"]
                        )

    def test_env_parse_vectors(self) -> None:
        doc = json.loads((VECTORS_DIR / "env-parse.json").read_text(encoding="utf-8"))
        for case in doc["pgsim_workers"]:
            with self.subTest(name=case["name"]):
                if case["ok"]:
                    got = parse_active_workers(case["raw"])
                    typed = ActiveWorkers.parse(case["raw"])
                    if case["workers"] is None:
                        self.assertIsNone(got)
                        self.assertTrue(typed.is_all)
                    else:
                        self.assertEqual(got, frozenset(case["workers"]))
                        self.assertEqual(
                            typed.subset,
                            frozenset(WorkerId(w) for w in case["workers"]),
                        )
                else:
                    with self.assertRaises(ValueError):
                        parse_active_workers(case["raw"])

    def test_rpc_framing_vectors_typed_codec(self) -> None:
        doc = json.loads((VECTORS_DIR / "rpc-framing.json").read_text(encoding="utf-8"))
        self.assertEqual(doc["protocol_version"], PROTOCOL_VERSION)

        typed_requests: list[tuple[str, RpcRequest]] = [
            ("hello", HelloRequest(protocol_version=1, sdk="python", sdk_version="0.1.0-dev")),
            ("hello_minimal", HelloRequest(protocol_version=1, sdk=None, sdk_version=None)),
            ("register", RegisterRequest(worker=WorkerId(1))),
            ("checkpoint", CheckpointRequest(worker=WorkerId(1), label=CheckpointLabel("after_begin"))),
            ("parked", ParkedRequest(worker=WorkerId(1))),
            ("unparked", UnparkedRequest(worker=WorkerId(1))),
            ("done", DoneRequest(worker=WorkerId(1))),
            ("choose", ChooseRequest(worker=WorkerId(1), domain_len=ChoiceDomain(4))),
            ("status", StatusRequest()),
            ("shutdown", ShutdownRequest()),
        ]
        req_vectors = {entry["name"]: entry["payload"] for entry in doc["requests"]}
        for name, req in typed_requests:
            with self.subTest(direction="request", name=name):
                encoded = encode_request_line(req)
                self.assertTrue(encoded.endswith(b"\n"))
                self.assertEqual(json.loads(encoded.decode("utf-8")), req_vectors[name])

        resp_vectors = {entry["name"]: entry["payload"] for entry in doc["responses"]}
        decoded_hello = decode_response_line(
            (json.dumps(resp_vectors["hello"]) + "\n").encode("utf-8"),
            DEFAULT_MAX_LINE_BYTES,
        )
        self.assertEqual(
            expect_hello(decoded_hello),
            HelloResponse(1, "0.1.0-dev", ("checkpoint", "reset_sql", "replay")),
        )
        decoded_ok = decode_response_line(
            (json.dumps(resp_vectors["ok"]) + "\n").encode("utf-8"),
            DEFAULT_MAX_LINE_BYTES,
        )
        self.assertEqual(decoded_ok, OkResponse())
        expect_ok(decoded_ok, "register")

        decoded_choice = decode_response_line(
            (json.dumps(resp_vectors["choice"]) + "\n").encode("utf-8"),
            DEFAULT_MAX_LINE_BYTES,
        )
        self.assertEqual(decoded_choice, ChoiceResponse(2))
        self.assertEqual(expect_choice(decoded_choice, ChoiceDomain(4)), 2)

        decoded_status = decode_response_line(
            (json.dumps(resp_vectors["status"]) + "\n").encode("utf-8"),
            DEFAULT_MAX_LINE_BYTES,
        )
        status = expect_status(decoded_status)
        self.assertEqual(
            status,
            StatusResponse(workers={WorkerId(1): "runnable", WorkerId(2): "done"}, step=14),
        )

        decoded_error = decode_response_line(
            (json.dumps(resp_vectors["error"]) + "\n").encode("utf-8"),
            DEFAULT_MAX_LINE_BYTES,
        )
        self.assertEqual(decoded_error, ErrorResponse(resp_vectors["error"]["message"]))
        with self.assertRaises(ControlRpcError) as ctx:
            expect_hello(decoded_error)
        self.assertEqual(ctx.exception.status_code, "error")
        self.assertEqual(ctx.exception.message, resp_vectors["error"]["message"])

    def test_hello_mismatch_and_checkpoint_validation(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] == "hello":
                return {
                    "status": "hello",
                    "protocol_version": 999,
                    "pgsim_version": "9.9.9",
                    "capabilities": [],
                }
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                with self.assertRaises(ProtocolMismatchError) as ctx:
                    rpc.hello()
                self.assertEqual(ctx.exception.server_version, 999)
                self.assertEqual(ctx.exception.expected_version, PROTOCOL_VERSION)
                worker = Worker(1, rpc, proxy_addr="127.0.0.1:6432")
                self.assertEqual(validate_checkpoint_label("valid_label_123"), "valid_label_123")
                worker.checkpoint("valid_label_123")
                for bad in ("", "a\nb", "a\x00b", "a\x7fb", "x" * (MAX_CHECKPOINT_LABEL_BYTES + 1)):
                    with self.assertRaises(ValueError):
                        worker.checkpoint(bad)
        self.assertGreater(DEFAULT_MAX_LINE_BYTES, 0)
        self.assertGreater(DEFAULT_RPC_TIMEOUT_SECONDS, 0)
        self.assertGreater(DEFAULT_STARTUP_TIMEOUT_SECONDS, 0)
        self.assertGreater(DEFAULT_SHUTDOWN_TIMEOUT_SECONDS, 0)

    def test_harness_from_env_eager_validation(self) -> None:
        base = {
            "PGSIM_RPC_ADDR": "127.0.0.1:1",
            "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
            "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
            "PGSIM_PROXY_URL": "postgres://postgres@127.0.0.1:6432/db",
        }
        bad_overrides: list[dict[str, str]] = [
            {"PGSIM_PROXY_ADDR": "bad-addr"},
            {"PGSIM_UPSTREAM_URL": "http://127.0.0.1:5432/db"},
            {"PGSIM_PROXY_URL": "not-a-url"},
            {"PGSIM_WORKERS": "1,,2"},
        ]
        for override in bad_overrides:
            env = {**base, **override}
            with self.subTest(override=override):
                with self.assertRaises(ValueError):
                    Harness.from_env(env)
                with self.assertRaises(ValueError):
                    asyncio.run(AsyncHarness.from_env(env))

    def test_harness_from_env_filters_workers_and_propagates_errors(self) -> None:
        events: list[tuple[str, int | None]] = []
        lock = threading.Lock()

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            with lock:
                events.append((req["op"], req.get("worker")))
            if req["op"] == "hello":
                return {
                    "status": "hello",
                    "protocol_version": 1,
                    "pgsim_version": "0.1.0-dev",
                    "capabilities": ["checkpoint"],
                }
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            env = {
                "PGSIM_RPC_ADDR": server.addr,
                "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
                "PGSIM_RUN_INDEX": "3",
                "PGSIM_PHASE": "shrink",
                "PGSIM_WORKERS": "1, 3",
            }
            seen: list[int] = []
            with Harness.from_env(env) as h:
                self.assertEqual(h.run_index, 3)
                self.assertEqual(h.phase, "shrink")
                self.assertTrue(h.is_worker_active(1))
                self.assertFalse(h.is_worker_active(2))
                self.assertTrue(h.is_worker_active(3))
                res = h.run_workers(
                    {
                        1: lambda w: (seen.append(w.id), w.checkpoint("w1"), "ok1")[2],
                        2: lambda w: (seen.append(w.id), "skip")[1],
                        3: lambda w: (seen.append(w.id), "ok3")[1],
                    }
                )
                self.assertEqual(res, {1: "ok1", 3: "ok3"})
                self.assertEqual(sorted(seen), [1, 3])
                with self.assertRaisesRegex(RuntimeError, "worker boom"):
                    h.run_workers({1: lambda _w: (_ for _ in ()).throw(RuntimeError("worker boom"))})

        ops = [op for op, _ in events]
        self.assertIn("register", ops)
        self.assertIn("checkpoint", ops)
        self.assertGreaterEqual(ops.count("done"), 3)

    def test_async_client_worker_and_harness(self) -> None:
        def handler(req: dict[str, Any]) -> dict[str, Any]:
            op = req["op"]
            if op == "hello":
                return {
                    "status": "hello",
                    "protocol_version": 1,
                    "pgsim_version": "0.1.0-dev",
                    "capabilities": ["checkpoint", "reset_sql", "replay"],
                }
            if op == "choose":
                return {"status": "choice", "value": 1}
            if op == "status":
                return {"status": "status", "workers": {"1": "runnable"}, "step": 2}
            return {"status": "ok"}

        async def run() -> None:
            with _MockRpcServer(handler) as server:
                async with await AsyncControlRpcClient.from_addr(server.addr) as rpc:
                    hello = await rpc.hello()
                    self.assertEqual(
                        hello,
                        HelloResponse(1, "0.1.0-dev", ("checkpoint", "reset_sql", "replay")),
                    )
                    w = AsyncWorker(1, rpc, proxy_addr="127.0.0.1:6432")
                    await w.register()
                    await w.checkpoint("async_cp")
                    self.assertEqual(await w.any_choice(["a", "b", "c"]), "b")
                    status = await rpc.status()
                    self.assertEqual(status, StatusResponse({WorkerId(1): "runnable"}, 2))
                    await w.done()

                env = {
                    "PGSIM_RPC_ADDR": server.addr,
                    "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                    "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
                    "PGSIM_WORKERS": "2",
                }
                async with await AsyncHarness.from_env(env) as ah:
                    out = await ah.run_workers(
                        {
                            1: lambda _w: asyncio.sleep(0, result="no"),
                            2: lambda _w: asyncio.sleep(0, result="yes"),
                        }
                    )
                    self.assertEqual(out, {2: "yes"})

        asyncio.run(run())
        self.assertTrue(callable(AsyncProxySidecar.start))

    def test_post_ready_error_aborts_inflight_rpc_and_concurrent_close(self) -> None:
        from pgsim.errors import SidecarError

        with _MockRpcServer(lambda _req: None) as hanging_server:
            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{hanging_server.addr}\"}}\\n'\n"
                "sleep 0.08\n"
                'printf \'{"schema_version":1,"event":"error","error":{"code":"io_error","message":"proxy boom"}}\\n\'\n'
                "exec sleep 10\n",
            )
            # Sync: in-flight RPC fails promptly, close() raises SidecarError.
            sidecar = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            ).start()
            t0 = time.monotonic()
            with self.assertRaises(ControlRpcError):
                sidecar.worker(1)
            self.assertLess(time.monotonic() - t0, 1.5)
            with self.assertRaises(SidecarError) as err_ctx:
                sidecar.close()
            self.assertIn("proxy boom", str(err_ctx.exception))

            # Async: in-flight RPC fails promptly, close() raises SidecarError.
            async def run_async() -> None:
                asc = await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=1.0,
                )
                ta = time.monotonic()
                with self.assertRaises(ControlRpcError):
                    await asc.worker(1)
                self.assertLess(time.monotonic() - ta, 1.5)
                with self.assertRaises(SidecarError) as aerr_ctx:
                    await asc.close()
                self.assertIn("proxy boom", str(aerr_ctx.exception))

            asyncio.run(run_async())

        # Concurrent close() serializes shutdown RPC (called exactly once).
        shutdown_calls = 0
        count_lock = threading.Lock()

        def count_shutdown(req: dict[str, Any]) -> dict[str, Any]:
            nonlocal shutdown_calls
            if req["op"] == "shutdown":
                with count_lock:
                    shutdown_calls += 1
                time.sleep(0.1)
            return {"status": "ok"}

        with _MockRpcServer(count_shutdown) as server:
            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{server.addr}\"}}\\n'\n"
                'printf \'{"schema_version":1,"event":"completed","trace":{"ok":true},"observed_sites":[],"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":1,"duration_ms":2}\\n\'\n'
                "exec sleep 10\n",
            )
            sc = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            ).start()
            results: list[CompletedEvent | None] = []
            errors: list[BaseException] = []

            def do_close() -> None:
                try:
                    results.append(sc.close())
                except BaseException as exc:  # noqa: BLE001
                    errors.append(exc)

            t1 = threading.Thread(target=do_close)
            t2 = threading.Thread(target=do_close)
            t1.start()
            t2.start()
            t1.join(timeout=3.0)
            t2.join(timeout=3.0)
            self.assertEqual(errors, [])
            self.assertEqual(len(results), 2)
            self.assertIs(results[0], results[1])
            self.assertEqual(shutdown_calls, 1)

            shutdown_calls = 0

            async def run_async_concurrent_close() -> None:
                asc = await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=1.0,
                )
                c1, c2 = await asyncio.gather(asc.close(), asc.close())
                self.assertIs(c1, c2)
                self.assertEqual(shutdown_calls, 1)

            asyncio.run(run_async_concurrent_close())

    def test_hello_checks_requested_version_and_strict_schema_keys(self) -> None:
        # Unicode whitespace rejected by ActiveWorkers.parse.
        with self.assertRaises(ValueError):
            ActiveWorkers.parse("\u00a01")

        # Unknown extra keys rejected on all RpcResponse variants.
        for bad_line in (
            b'{"status":"ok","extra":1}\n',
            b'{"status":"hello","protocol_version":1,"pgsim_version":"0.1.0-dev","capabilities":[],"extra":1}\n',
            b'{"status":"hello","protocol_version":4294967296,"pgsim_version":"0.1.0-dev","capabilities":[]}\n',
            b'{"status":"choice","value":0,"extra":1}\n',
            b'{"status":"status","workers":{},"step":0,"extra":1}\n',
            b'{"status":"error","message":"m","extra":1}\n',
        ):
            with self.subTest(bad_line=bad_line):
                with self.assertRaises(ControlRpcError):
                    decode_response_line(bad_line, DEFAULT_MAX_LINE_BYTES)

        # hello(protocol_version=2) validates against requested version 2.
        def hello_v2(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] == "hello":
                return {
                    "status": "hello",
                    "protocol_version": req["protocol_version"],
                    "pgsim_version": "0.1.0-dev",
                    "capabilities": [],
                }
            return {"status": "ok"}

        with _MockRpcServer(hello_v2) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                resp = rpc.hello(protocol_version=2)
                self.assertEqual(resp.protocol_version, 2)

            async def check_async_v2() -> None:
                async with await AsyncControlRpcClient.from_addr(server.addr) as arpc:
                    resp2 = await arpc.hello(protocol_version=2)
                    self.assertEqual(resp2.protocol_version, 2)

            asyncio.run(check_async_v2())

    def test_async_cancel_closes_and_wait_closed_bounded(self) -> None:
        release = threading.Event()

        def hang_handler(_req: dict[str, Any]) -> dict[str, Any] | None:
            release.wait(timeout=2.0)
            return {"status": "ok"}

        async def run() -> None:
            with _MockRpcServer(hang_handler) as server:
                rpc = await AsyncControlRpcClient.from_addr(server.addr, timeout=5.0)
                try:
                    task = asyncio.create_task(rpc.register(1))
                    await asyncio.sleep(0.05)
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    with self.assertRaises(ControlRpcError) as ctx:
                        await rpc.register(2)
                    self.assertIn("closed", str(ctx.exception))
                finally:
                    release.set()
                    await rpc.close()

            transport = _FakeTransport()
            writer: Any = _HangingStreamWriter(transport)
            dummy = AsyncControlRpcClient(asyncio.StreamReader(), writer)
            start = time.monotonic()
            await dummy.close(close_timeout=0.05)
            self.assertLess(time.monotonic() - start, 1.0)
            self.assertTrue(transport.aborted)

        asyncio.run(run())

    def test_async_harness_waits_for_sibling_done_before_raising(self) -> None:
        done_workers: list[int] = []
        lock = threading.Lock()

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] == "done":
                with lock:
                    done_workers.append(int(req["worker"]))
            return {"status": "ok"}

        async def run() -> None:
            with _MockRpcServer(handler) as server:
                env = {
                    "PGSIM_RPC_ADDR": server.addr,
                    "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                    "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
                }
                async with await AsyncHarness.from_env(env) as ah:
                    async def fail_fast(_w: AsyncWorker) -> str:
                        await asyncio.sleep(0.01)
                        raise RuntimeError("sibling boom")

                    async def slow_ok(_w: AsyncWorker) -> str:
                        await asyncio.sleep(0.08)
                        return "ok"

                    with self.assertRaisesRegex(RuntimeError, "sibling boom"):
                        await ah.run_workers({1: fail_fast, 2: slow_ok})
                    self.assertEqual(sorted(done_workers), [1, 2])

        asyncio.run(run())

    def test_async_sidecar_large_completed_event_and_stderr_diagnostics(self) -> None:
        async def run() -> None:
            with tempfile.TemporaryDirectory() as tmp:
                fail_script = Path(tmp) / "fail_stderr.sh"
                fail_script.write_text(
                    "#!/bin/sh\nprintf 'async-startup-boom\\n' >&2\nexit 1\n",
                    encoding="utf-8",
                )
                fail_script.chmod(0o755)
                with self.assertRaises(SidecarStartupError) as ctx:
                    await AsyncProxySidecar.start(
                        "postgres://postgres@127.0.0.1:5432/db",
                        binary=str(fail_script),
                        startup_timeout=2.0,
                    )
                self.assertIn("async-startup-boom", str(ctx.exception))
                self.assertIn("async-startup-boom", ctx.exception.stderr)

                timeout_script = Path(tmp) / "timeout_stderr.sh"
                timeout_script.write_text(
                    "#!/bin/sh\nprintf 'async-timeout-hint\\n' >&2\nexec sleep 10\n",
                    encoding="utf-8",
                )
                timeout_script.chmod(0o755)
                with self.assertRaises(TimeoutError) as tctx:
                    await AsyncProxySidecar.start(
                        "postgres://postgres@127.0.0.1:5432/db",
                        binary=str(timeout_script),
                        startup_timeout=0.2,
                    )
                self.assertIn("async-timeout-hint", str(tctx.exception))

                pad = "p" * (128 * 1024)
                big_completed = json.dumps(
                    {
                        "schema_version": 1,
                        "event": "completed",
                        "trace": {"pad": pad},
                        "observed_sites": [],
                        "faults_fired": [],
                        "deadlocks": [],
                        "choices": [],
                        "coverage_features": 7,
                        "duration_ms": 12,
                    }
                )
                completed_path = Path(tmp) / "completed.json"
                completed_path.write_text(big_completed + "\n", encoding="utf-8")

                def handler(_req: dict[str, Any]) -> dict[str, Any]:
                    return {"status": "ok"}

                with _MockRpcServer(handler) as server:
                    ok_script = Path(tmp) / "big_completed.sh"
                    ok_script.write_text(
                        "#!/bin/sh\n"
                        f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{server.addr}\"}}\\n'\n"
                        f"cat '{completed_path}'\n"
                        "exec sleep 5\n",
                        encoding="utf-8",
                    )
                    ok_script.chmod(0o755)
                    sidecar = await AsyncProxySidecar.start(
                        "postgres://postgres@127.0.0.1:5432/db",
                        binary=str(ok_script),
                        startup_timeout=2.0,
                        shutdown_timeout=1.0,
                    )
                    completed = await sidecar.close()
                    self.assertIsNotNone(completed)
                    assert completed is not None
                    self.assertEqual(completed.coverage_features, 7)
                    self.assertEqual(completed.duration_ms, 12)
                    pad_value = completed.trace["pad"]
                    self.assertIsInstance(pad_value, str)
                    assert isinstance(pad_value, str)
                    self.assertEqual(len(pad_value), 128 * 1024)

        asyncio.run(run())

    def test_pytest_helpers(self) -> None:
        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:1\",\"rpc_listen\":\"{server.addr}\"}}\\n'\n"
                "exec sleep 5\n",
            )
            with pytest_helpers.pgsim_sidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            ) as sidecar:
                self.assertEqual(sidecar.rpc_endpoint, HostPort.parse(server.addr))

            env = {
                "PGSIM_RPC_ADDR": server.addr,
                "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
            }
            with patch.dict(os.environ, env, clear=False):
                with pytest_helpers.harness_from_env() as h:
                    self.assertEqual(h.proxy_endpoint, HostPort("127.0.0.1", 6432))

            recorded_scopes: list[str] = []
            fake_pytest = types.ModuleType("pytest")

            def _fake_fixture(
                *,
                scope: str = "function",
            ) -> Callable[[Callable[[], Iterator[ProxySidecar]]], Callable[[], Iterator[ProxySidecar]]]:
                recorded_scopes.append(scope)

                def _decorator(
                    fn: Callable[[], Iterator[ProxySidecar]],
                ) -> Callable[[], Iterator[ProxySidecar]]:
                    return fn

                return _decorator

            setattr(fake_pytest, "fixture", _fake_fixture)
            with patch.dict(sys.modules, {"pytest": fake_pytest}):
                fx = pytest_helpers.make_sidecar_fixture(
                    "postgres://postgres@127.0.0.1:5432/db",
                    scope="module",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=1.0,
                )
                self.assertEqual(recorded_scopes, ["module"])
                gen = fx()
                sc = next(gen)
                self.assertIsInstance(sc.ready_event, ReadyEvent)
                with self.assertRaises(StopIteration):
                    next(gen)

            with patch.dict(sys.modules, {"pytest": None}):
                with self.assertRaises(ImportError):
                    pytest_helpers.make_sidecar_fixture(
                        "postgres://postgres@127.0.0.1:5432/db",
                        binary=str(script),
                    )


class BinaryResolutionTests(unittest.TestCase):
    def test_explicit_and_env_precedence_and_empty_rejection(self) -> None:
        with patch.dict(os.environ, {"PGSIM_BIN": "/env/pgsim"}, clear=False):
            self.assertEqual(resolve_binary("/explicit/pgsim"), "/explicit/pgsim")
            self.assertEqual(resolve_binary(), "/env/pgsim")
            with self.assertRaises(ValueError):
                resolve_binary("")
            with self.assertRaises(ValueError):
                resolve_binary("   ")

        with patch.dict(os.environ, {"PGSIM_BIN": ""}, clear=False):
            with self.assertRaises(ValueError):
                resolve_binary()
            self.assertEqual(resolve_binary("/explicit/pgsim"), "/explicit/pgsim")

        with patch.dict(os.environ, {"PGSIM_BIN": "   "}, clear=False):
            with self.assertRaises(ValueError):
                resolve_binary()

    def test_scripts_dir_discovery_and_which_fallback(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            exe_dir = Path(tmp) / "venv" / "bin"
            exe_dir.mkdir(parents=True)
            scripts_dir = Path(tmp) / "scripts"
            scripts_dir.mkdir(parents=True)

            env = {k: v for k, v in os.environ.items() if k != "PGSIM_BIN"}
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "executable", str(exe_dir / "python")),
                patch("pgsim.binary.sysconfig.get_path", return_value=str(scripts_dir)),
                patch("pgsim.binary.shutil.which", return_value="/path/pgsim"),
            ):
                # Non-executable file and directory are ignored.
                non_exec = exe_dir / "pgsim"
                non_exec.write_text("#!/bin/sh\n", encoding="utf-8")
                non_exec.chmod(0o644)
                (scripts_dir / "pgsim").mkdir()
                self.assertEqual(resolve_binary(), "/path/pgsim")

                # Stray Windows executable is ignored on POSIX.
                (scripts_dir / "pgsim").rmdir()
                if os.name != "nt":
                    stray_exe = scripts_dir / "pgsim.exe"
                    stray_exe.write_text("stub", encoding="utf-8")
                    stray_exe.chmod(0o755)
                    self.assertEqual(resolve_binary(), "/path/pgsim")
                    stray_exe.unlink()

                # Executable binary in sysconfig scripts dir wins over PATH.
                scripts_bin = scripts_dir / ("pgsim.exe" if os.name == "nt" else "pgsim")
                scripts_bin.write_text("stub", encoding="utf-8")
                scripts_bin.chmod(0o755)
                self.assertEqual(resolve_binary(), str(scripts_bin))

                # Executable binary next to sys.executable wins over sysconfig scripts dir.
                non_exec.chmod(0o755)
                self.assertEqual(resolve_binary(), str(non_exec))

                # SidecarConfig.create wires resolve_binary.
                cfg = SidecarConfig.create("postgres://postgres@127.0.0.1:5432/db")
                self.assertEqual(cfg.binary, str(non_exec))

            # Fallback to literal "pgsim" when absent from scripts dirs and PATH.
            with (
                patch.dict(os.environ, env, clear=True),
                patch.object(sys, "executable", str(exe_dir / "python")),
                patch("pgsim.binary.sysconfig.get_path", return_value=None),
                patch("pgsim.binary.shutil.which", return_value=None),
            ):
                non_exec.unlink()
                self.assertEqual(resolve_binary(), "pgsim")


class ErgonomicsAndRunnerTests(unittest.TestCase):
    def test_worker_url_property_and_validation(self) -> None:
        def handler(_req: dict[str, Any]) -> dict[str, Any]:
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                w = Worker(
                    7,
                    rpc,
                    proxy_addr="127.0.0.1:6432",
                    proxy_url="postgres://alice@127.0.0.1:5432/app?sslmode=disable",
                )
                self.assertEqual(
                    w.url,
                    "postgres://alice@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:7",
                )
                self.assertEqual(
                    w.connection_url("postgres://bob@127.0.0.1:5432/other"),
                    "postgres://bob@127.0.0.1:6432/other?application_name=pgsim:7",
                )

                no_url = Worker(1, rpc, proxy_addr="127.0.0.1:6432")
                with self.assertRaisesRegex(ValueError, "proxy_url"):
                    _ = no_url.url

                no_endpoint = Worker(
                    1,
                    rpc,
                    proxy_url="postgres://alice@127.0.0.1:5432/app",
                )
                with self.assertRaisesRegex(ValueError, "proxy endpoint"):
                    _ = no_endpoint.url

            env = {
                "PGSIM_RPC_ADDR": server.addr,
                "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db?sslmode=disable",
            }
            with Harness.from_env(env) as h:
                self.assertEqual(
                    h.worker(3).url,
                    "postgres://postgres@127.0.0.1:6432/db?sslmode=disable&application_name=pgsim:3",
                )

            script = _write_script(
                self,
                f"printf '{{\"schema_version\":1,\"event\":\"ready\",\"protocol_version\":1,\"pgsim_version\":\"0.1.0-dev\",\"proxy_listen\":\"127.0.0.1:6444\",\"rpc_listen\":\"{server.addr}\"}}\\n'\n"
                "exec sleep 5\n",
            )
            with ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            ) as sc:
                self.assertEqual(
                    sc.worker(4).url,
                    "postgres://postgres@127.0.0.1:6444/db?application_name=pgsim:4",
                )

            async def check_async() -> None:
                async with await AsyncHarness.from_env(env) as ah:
                    self.assertEqual(
                        ah.worker(5).url,
                        "postgres://postgres@127.0.0.1:6432/db?sslmode=disable&application_name=pgsim:5",
                    )

                async with await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script),
                    startup_timeout=2.0,
                    shutdown_timeout=1.0,
                ) as asc:
                    self.assertEqual(
                        (await asc.worker(6)).url,
                        "postgres://postgres@127.0.0.1:6444/db?application_name=pgsim:6",
                    )

            asyncio.run(check_async())

    def test_preregistration_order_and_run_helper_sync_and_async(self) -> None:
        events: list[str] = []
        lock = threading.Lock()

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            if req["op"] in ("register", "done"):
                with lock:
                    events.append(f"{req['op']}:{req['worker']}")
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            env = {
                "PGSIM_RPC_ADDR": server.addr,
                "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
            }
            with Harness.from_env(env) as h:
                res = h.run(
                    lambda w: (events.append(f"cb:{w.id}"), w.id * 10)[1],
                    lambda w: (events.append(f"cb:{w.id}"), w.id * 10)[1],
                    lambda w: (events.append(f"cb:{w.id}"), w.id * 10)[1],
                )
            self.assertEqual(res, {1: 10, 2: 20, 3: 30})
            self.assertEqual(events[:3], ["register:1", "register:2", "register:3"])
            first_cb = min(i for i, e in enumerate(events) if e.startswith("cb:"))
            last_reg = max(i for i, e in enumerate(events) if e.startswith("register:"))
            self.assertLess(last_reg, first_cb)
            self.assertEqual(sorted(e for e in events if e.startswith("done:")), ["done:1", "done:2", "done:3"])

            events.clear()

            async def run_async() -> None:
                async with await AsyncHarness.from_env(env) as ah:
                    async def make_cb(w: AsyncWorker) -> int:
                        events.append(f"cb:{w.id}")
                        await asyncio.sleep(0)
                        return w.id * 100

                    out = await ah.run(make_cb, make_cb, make_cb)
                    self.assertEqual(out, {1: 100, 2: 200, 3: 300})

            asyncio.run(run_async())
            self.assertEqual(events[:3], ["register:1", "register:2", "register:3"])
            first_cb = min(i for i, e in enumerate(events) if e.startswith("cb:"))
            last_reg = max(i for i, e in enumerate(events) if e.startswith("register:"))
            self.assertLess(last_reg, first_cb)
            self.assertEqual(sorted(e for e in events if e.startswith("done:")), ["done:1", "done:2", "done:3"])

    def test_preregistration_failure_cleans_up_registered_workers(self) -> None:
        events: list[str] = []
        cb_called: list[int] = []
        lock = threading.Lock()

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            op = req["op"]
            wid = req.get("worker")
            with lock:
                events.append(f"{op}:{wid}")
            if op == "register" and wid == 2:
                return {"status": "error", "message": "reg failed for 2"}
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            env = {
                "PGSIM_RPC_ADDR": server.addr,
                "PGSIM_PROXY_ADDR": "127.0.0.1:6432",
                "PGSIM_UPSTREAM_URL": "postgres://postgres@127.0.0.1:5432/db",
            }
            with Harness.from_env(env) as h:
                with self.assertRaises(ControlRpcError):
                    h.run_workers(
                        {
                            1: lambda w: cb_called.append(w.id),
                            2: lambda w: cb_called.append(w.id),
                        }
                    )
            self.assertEqual(cb_called, [])
            self.assertEqual(events, ["register:1", "register:2", "done:1"])

            events.clear()

            async def run_async() -> None:
                async with await AsyncHarness.from_env(env) as ah:
                    async def cb(w: AsyncWorker) -> None:
                        cb_called.append(w.id)

                    with self.assertRaises(ControlRpcError):
                        await ah.run_workers({1: cb, 2: cb})

            asyncio.run(run_async())
            self.assertEqual(cb_called, [])
            self.assertEqual(events, ["register:1", "register:2", "done:1"])

    def test_explore_and_sweep_runner_args_and_json_parsing(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_bin = Path(tmp) / "fake_pgsim.py"
            fake_bin.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "args = sys.argv[1:]\n"
                "mode = os.environ.get('FAKE_MODE', 'pass')\n"
                "if mode == 'invalid_json':\n"
                "    print('not-json')\n"
                "    sys.exit(2)\n"
                "if mode == 'non_object':\n"
                "    print('[1,2,3]')\n"
                "    sys.exit(0)\n"
                "if mode == 'timeout':\n"
                "    import time; time.sleep(5)\n"
                "if args[0] == 'explore':\n"
                "    if mode == 'fail':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'explore', 'outcome': 'failure_found',\n"
                "            'status': 'failure_found', 'duration_ms': 5, 'runs_executed': 3,\n"
                "            'reason': 'lost update', 'choices': [], 'trace_out': '/tmp/e.trace',\n"
                "            'observed_site_count': 4, 'deadlocks': [], 'coverage_features': 2,\n"
                "            'argv': args,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'explore', 'outcome': 'all_passed',\n"
                "        'status': 'all_passed', 'duration_ms': 5, 'runs_executed': 6,\n"
                "        'pruned_branches': 2, 'diverged_branches': 1, 'choices': [],\n"
                "        'observed_site_count': 4, 'deadlocks': [], 'coverage_features': 3,\n"
                "        'argv': args,\n"
                "    }))\n"
                "elif args[0] == 'sweep':\n"
                "    if mode == 'fail':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'sweep', 'outcome': 'failure_found',\n"
                "            'status': 'failure_found', 'duration_ms': 5, 'faults_tested': 2,\n"
                "            'reason': 'dup ledger', 'fault': {'worker': 1, 'site_index': 2, 'kind': 'AmbiguousCommit'},\n"
                "            'trace_out': '/tmp/s.trace', 'observed_site_count': 3,\n"
                "            'faults_fired': [], 'deadlocks': [], 'coverage_features': 1,\n"
                "            'argv': args,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'sweep', 'outcome': 'all_passed',\n"
                "        'status': 'all_passed', 'duration_ms': 5, 'faults_tested': 4,\n"
                "        'observed_site_count': 3, 'faults_fired': [], 'deadlocks': [],\n"
                "        'coverage_features': 2, 'argv': args,\n"
                "    }))\n",
                encoding="utf-8",
            )
            fake_bin.chmod(0o755)
            upstream = "postgres://postgres@127.0.0.1:5432/db"

            # Explore all_passed with all flags.
            exp_ok = explore(
                [sys.executable, "app.py"],
                upstream=upstream,
                reset_sql="TRUNCATE t;",
                max_choice_runs=2,
                max_choice_depth=3,
                max_dpor_runs=16,
                max_preemptions=1,
                max_steps=50,
                trace_out="/tmp/e.trace",
                binary=str(fake_bin),
            )
            self.assertIsInstance(exp_ok, ExploreResult)
            self.assertTrue(exp_ok.ok)
            self.assertEqual(exp_ok.outcome, "all_passed")
            self.assertEqual(exp_ok.runs_executed, 6)
            self.assertEqual(exp_ok.pruned_branches, 2)
            self.assertEqual(exp_ok.diverged_branches, 1)
            self.assertIsNone(exp_ok.reason)
            self.assertEqual(exp_ok.returncode, 0)
            self.assertEqual(
                exp_ok.raw["argv"],
                [
                    "explore",
                    "--upstream",
                    upstream,
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--max-choice-runs",
                    "2",
                    "--max-choice-depth",
                    "3",
                    "--max-dpor-runs",
                    "16",
                    "--max-preemptions",
                    "1",
                    "--max-steps",
                    "50",
                    "--trace-out",
                    "/tmp/e.trace",
                    "--json",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            # Explore domain failure returns ok=False.
            exp_fail = explore(
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={**os.environ, "FAKE_MODE": "fail"},
            )
            self.assertFalse(exp_fail.ok)
            self.assertEqual(exp_fail.outcome, "failure_found")
            self.assertEqual(exp_fail.runs_executed, 3)
            self.assertEqual(exp_fail.reason, "lost update")
            self.assertEqual(exp_fail.trace_out, "/tmp/e.trace")
            self.assertEqual(exp_fail.returncode, 1)

            # Sweep all_passed with all flags.
            sw_ok = sweep(
                [sys.executable, "app.py"],
                upstream=upstream,
                fault_kinds=("statement_timeout", "read_only_transaction"),
                site_kinds=("executable_query",),
                workers=(1, WorkerId(2)),
                fingerprints=("0xdeadbeef",),
                fault_policy="strict",
                include_tx_control=True,
                max_faults=10,
                reset_sql="TRUNCATE t;",
                trace_out="/tmp/s.trace",
                binary=str(fake_bin),
            )
            self.assertIsInstance(sw_ok, SweepResult)
            self.assertTrue(sw_ok.ok)
            self.assertEqual(sw_ok.outcome, "all_passed")
            self.assertEqual(sw_ok.faults_tested, 4)
            self.assertIsNone(sw_ok.fault)
            self.assertEqual(
                sw_ok.raw["argv"],
                [
                    "sweep",
                    "--upstream",
                    upstream,
                    "--fault-kind",
                    "statement_timeout",
                    "--fault-kind",
                    "read_only_transaction",
                    "--site-kind",
                    "executable_query",
                    "--worker",
                    "1",
                    "--worker",
                    "2",
                    "--fingerprint",
                    "0xdeadbeef",
                    "--fault-policy",
                    "strict",
                    "--include-tx-control",
                    "--max-faults",
                    "10",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--trace-out",
                    "/tmp/s.trace",
                    "--json",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            # Sweep domain failure returns ok=False with formatted fault.
            sw_fail = sweep(
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={**os.environ, "FAKE_MODE": "fail"},
            )
            self.assertFalse(sw_fail.ok)
            self.assertEqual(sw_fail.outcome, "failure_found")
            self.assertEqual(sw_fail.faults_tested, 2)
            self.assertEqual(sw_fail.reason, "dup ledger")
            self.assertEqual(sw_fail.fault, "w1@2:AmbiguousCommit")
            self.assertEqual(sw_fail.trace_out, "/tmp/s.trace")
            self.assertEqual(sw_fail.returncode, 1)

            # Error paths raise RuntimeError.
            with self.assertRaisesRegex(RuntimeError, "invalid JSON"):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={**os.environ, "FAKE_MODE": "invalid_json"},
                )
            with self.assertRaisesRegex(RuntimeError, "must be an object"):
                sweep(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={**os.environ, "FAKE_MODE": "non_object"},
                )
            with self.assertRaisesRegex(RuntimeError, "timed out"):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={**os.environ, "FAKE_MODE": "timeout"},
                    timeout=0.1,
                )
            with self.assertRaisesRegex(RuntimeError, "failed to execute"):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(Path(tmp) / "does-not-exist"),
                )
            with self.assertRaises(ValueError):
                explore([], upstream=upstream, binary=str(fake_bin))
            with self.assertRaises(TypeError):
                sweep("app", upstream=upstream, binary=str(fake_bin))  # type: ignore[arg-type]


if __name__ == "__main__":
    unittest.main()
