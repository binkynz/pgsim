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
    AsyncControlRpcClient,
    AsyncHarness,
    AsyncProxySidecar,
    AsyncWorker,
    AttributionMode,
    ChoiceDecision,
    ControlRpcClient,
    ControlRpcError,
    EvolutionInput,
    ExploreResult,
    ExternalFault,
    FuzzResult,
    Harness,
    MAX_SIM_TIMESTAMP_MICROS,
    MIN_SIM_TIMESTAMP_MICROS,
    NextCommands,
    PgsimError,
    PreemptionPoint,
    ProtocolMismatchError,
    ProxySidecar,
    ReplayResult,
    ScheduledFault,
    ShrinkResult,
    ShrunkSummary,
    SidecarError,
    SidecarProtocolError,
    SidecarStartupError,
    SidecarStateError,
    SweepResult,
    TriggeredFault,
    UpstreamTlsMode,
    VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    VerifyEntryResult,
    VerifyResult,
    VerifyTraceStatus,
    Worker,
    explore,
    fuzz,
    replay,
    resolve_binary,
    shrink,
    sweep,
    verify,
)
from pgsim.protocol import (  # noqa: E402
    ActiveWorkers,
    AdvanceClockRequest,
    AttributionModeInput,
    CheckpointLabel,
    CheckpointRequest,
    ChoiceDomain,
    ChoiceResponse,
    ChooseRequest,
    ClockNowRequest,
    ClockResponse,
    CompletedEvent,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_RPC_TIMEOUT_SECONDS,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    DivergenceMode,
    DoneRequest,
    EffectLabel,
    ErrorEvent,
    ErrorResponse,
    ExploreDivergence,
    ExternalStepRequest,
    ExternalStepResponse,
    FaultKind,
    FaultPolicy,
    HarnessEnv,
    HelloRequest,
    HelloResponse,
    HostPort,
    IsolationLevel,
    ListenAddress,
    MAX_CHECKPOINT_LABEL_BYTES,
    MAX_EFFECT_LABEL_BYTES,
    MAX_SIM_TIMESTAMP_MICROS as PROTOCOL_MAX_SIM_TIMESTAMP_MICROS,
    MAX_WORKER_ID,
    MIN_SIM_TIMESTAMP_MICROS as PROTOCOL_MIN_SIM_TIMESTAMP_MICROS,
    NonEmptyCommand,
    OkResponse,
    PROTOCOL_VERSION,
    ParkedRequest,
    PostgresEndpoint,
    ProxyMode,
    ReadyEvent,
    RegisterRequest,
    ReplayMode,
    RpcRequest,
    SamplingStrategy,
    ShutdownRequest,
    SidecarConfig,
    SidecarMode,
    SiteKind,
    SqlFingerprint,
    StatusRequest,
    StatusResponse,
    UnparkedRequest,
    UpstreamTlsModeInput,
    VIRTUAL_CLOCK_SEARCH_PATH_SQL as PROTOCOL_VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    WorkerId,
    decode_response_line,
    encode_request_line,
    expect_choice,
    expect_clock,
    expect_external_step,
    expect_hello,
    expect_ok,
    expect_status,
    parse_active_workers,
    parse_host_port,
    parse_sidecar_event_line,
    rewrite_endpoint_with_app_name,
    validate_checkpoint_label,
    validate_effect_label,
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
            setup_sql="CREATE TABLE items(id int);",
            reset_sql="TRUNCATE items;",
        )
        cmd = cfg.build_command()
        self.assertIn("--setup-sql", cmd)
        self.assertIn("CREATE TABLE items(id int);", cmd)
        self.assertIn("--reset-sql", cmd)
        self.assertIn("TRUNCATE items;", cmd)
        self.assertLess(cmd.index("--setup-sql"), cmd.index("--reset-sql"))

        replay_cfg = SidecarConfig.create(
            "postgres://postgres@127.0.0.1:5432/db",
            binary="/usr/bin/pgsim",
            replay_trace="/tmp/fail.trace",
            setup_sql="CREATE TABLE items(id int);",
            reset_sql="TRUNCATE items;",
            divergence="fallback",
        )
        rcmd = replay_cfg.build_command()
        self.assertEqual(rcmd[:3], ("/usr/bin/pgsim", "replay", "/tmp/fail.trace"))
        self.assertIn("--divergence", rcmd)
        self.assertIn("fallback", rcmd)
        self.assertIn("--setup-sql", rcmd)
        self.assertLess(rcmd.index("--setup-sql"), rcmd.index("--reset-sql"))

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
                "observed_sites": [
                    {
                        "worker": 1,
                        "index": 0,
                        "kind": "executable_query",
                        "sql_fingerprint": "0123456789abcdef",
                        "isolation": "read_committed",
                    }
                ],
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

        # Exact limit with CRLF succeeds; limit+1 with LF or limit with bare CR fails.
        exact_payload = b'{"status":"ok"}'
        self.assertEqual(
            decode_response_line(exact_payload + b"\r\n", len(exact_payload)),
            OkResponse(),
        )
        with self.assertRaises(ControlRpcError):
            decode_response_line(exact_payload + b" \n", len(exact_payload))
        with self.assertRaises(ControlRpcError):
            decode_response_line(exact_payload + b"\r", len(exact_payload))

        # Wire-level sync and async clients accept exact max_line_bytes + CRLF.
        def _serve_exact_crlf() -> tuple[socket.socket, int, threading.Thread]:
            srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv.bind(("127.0.0.1", 0))
            srv.listen(2)
            port = srv.getsockname()[1]

            def _accept_loop() -> None:
                for _ in range(2):
                    conn, _ = srv.accept()
                    with conn:
                        conn.recv(4096)
                        conn.sendall(exact_payload + b"\r\n")

            thread = threading.Thread(target=_accept_loop, daemon=True)
            thread.start()
            return srv, port, thread

        srv, port, thread = _serve_exact_crlf()
        try:
            with ControlRpcClient("127.0.0.1", port, max_line_bytes=len(exact_payload)) as rpc:
                self.assertEqual(rpc.send(StatusRequest()), OkResponse())

            async def check_async_crlf() -> None:
                async with await AsyncControlRpcClient.connect(
                    "127.0.0.1", port, max_line_bytes=len(exact_payload)
                ) as arpc:
                    self.assertEqual(await arpc.send(StatusRequest()), OkResponse())

            asyncio.run(check_async_crlf())
        finally:
            thread.join(timeout=2.0)
            srv.close()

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
            cwd_dir = Path(tmp) / "sub"
            cwd_dir.mkdir()
            fake_bin = Path(tmp) / "fake_pgsim.py"
            fake_bin.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "args = sys.argv[1:]\n"
                "cwd = os.getcwd()\n"
                "mode = os.environ.get('FAKE_MODE', 'pass')\n"
                "if mode == 'invalid_json':\n"
                "    print('not-json')\n"
                "    sys.stderr.write('bad-stderr\\n')\n"
                "    sys.exit(2)\n"
                "if mode == 'non_object':\n"
                "    print('[1,2,3]')\n"
                "    sys.exit(0)\n"
                "if mode == 'timeout':\n"
                "    import time; time.sleep(5)\n"
                "if mode == 'schema_v2':\n"
                "    print(json.dumps({'schema_version': 2, 'command': args[0], 'outcome': 'all_passed', 'duration_ms': 1}))\n"
                "    sys.exit(0)\n"
                "if mode == 'schema_bool':\n"
                "    print(json.dumps({'schema_version': True, 'command': args[0], 'outcome': 'all_passed', 'duration_ms': 1}))\n"
                "    sys.exit(0)\n"
                "if mode == 'error_env':\n"
                "    print(json.dumps({'schema_version': 1, 'command': args[0], 'outcome': 'error', 'error': {'code': 'bad_args', 'message': 'boom'}}))\n"
                "    sys.stderr.write('cli-err-tail\\n')\n"
                "    sys.exit(2)\n"
                "if mode == 'bad_fp':\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'sweep', 'outcome': 'failure_found', 'duration_ms': 5,\n"
                "        'data': {\n"
                "            'faults_tested': 1,\n"
                "            'fault': {'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit'},\n"
                "            'triggered_fault': {'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit', 'sql_fingerprint': '0xDEADBEEF'},\n"
                "            'observed_site_count': 3, 'faults_fired': [], 'deadlocks': [], 'coverage_features': 1,\n"
                "        },\n"
                "    }))\n"
                "    sys.exit(1)\n"
                "if mode == 'missing_required':\n"
                "    print(json.dumps({'schema_version': 1, 'command': args[0], 'outcome': 'all_passed', 'duration_ms': 1, 'data': {}}))\n"
                "    sys.exit(0)\n"
                "next_cmds = {\n"
                "    'inspect': 'pgsim inspect /tmp/out.trace',\n"
                "    'replay': 'pgsim replay /tmp/out.trace --upstream postgres://postgres@127.0.0.1:5432/db',\n"
                "    'shrink': 'pgsim shrink /tmp/out.trace --upstream postgres://postgres@127.0.0.1:5432/db -- <cmd>',\n"
                "}\n"
                "if args[0] == 'explore':\n"
                "    if mode == 'fail':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'explore', 'outcome': 'failure_found', 'duration_ms': 12,\n"
                "            'data': {\n"
                "                'runs_executed': 3, 'run_index': 2, 'reason': 'lost update',\n"
                "                'choices': [{'index': 0, 'worker': 1, 'domain_len': 2, 'value': 1}],\n"
                "                'trace_out': '/tmp/e.trace', 'observed_site_count': 4,\n"
                "                'deadlocks': [[1, 2]], 'coverage_features': 2,\n"
                "                'harness_stdout_tail': 'out', 'harness_stderr_tail': 'err', 'harness_exit_code': 1,\n"
                "                'next_commands': next_cmds,\n"
                "                'shrunk': {'outcome': 'not_reproduced', 'initial_size': 3, 'evaluations': 1},\n"
                "            },\n"
                "            'argv': args, 'cwd': cwd,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'explore', 'outcome': 'all_passed', 'duration_ms': 5,\n"
                "        'data': {\n"
                "            'runs_executed': 6, 'pruned_branches': 2, 'diverged_branches': 1, 'choices': [],\n"
                "            'observed_site_count': 4, 'deadlocks': [], 'coverage_features': 3,\n"
                "        },\n"
                "        'argv': args, 'cwd': cwd,\n"
                "    }))\n"
                "elif args[0] == 'sweep':\n"
                "    if mode == 'fail':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'sweep', 'outcome': 'failure_found', 'duration_ms': 9,\n"
                "            'data': {\n"
                "                'faults_tested': 2, 'reason': 'dup ledger',\n"
                "                'fault': {'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit'},\n"
                "                'triggered_fault': {\n"
                "                    'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit',\n"
                "                    'site_kind': 'commit_boundary', 'sql_fingerprint': 'deadbeef01234567',\n"
                "                    'isolation': 'read_committed',\n"
                "                },\n"
                "                'trace_out': '/tmp/s.trace', 'observed_site_count': 3,\n"
                "                'faults_fired': [{'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit'}],\n"
                "                'deadlocks': [], 'coverage_features': 1,\n"
                "                'harness_stdout_tail': 'sw-out', 'harness_stderr_tail': 'sw-err', 'harness_exit_code': 1,\n"
                "                'next_commands': next_cmds,\n"
                "                'shrunk': {\n"
                "                    'outcome': 'reproduced', 'initial_size': 5, 'final_size': 2, 'evaluations': 6,\n"
                "                    'workers': [1], 'faults': [{'worker': 1, 'site_index': 2, 'kind': 'ambiguous_commit'}],\n"
                "                    'preemptions': [], 'choices': [],\n"
                "                },\n"
                "            },\n"
                "            'argv': args, 'cwd': cwd,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'sweep', 'outcome': 'all_passed', 'duration_ms': 5,\n"
                "        'data': {\n"
                "            'faults_tested': 4, 'observed_site_count': 3, 'faults_fired': [], 'deadlocks': [],\n"
                "            'coverage_features': 2,\n"
                "        },\n"
                "        'argv': args, 'cwd': cwd,\n"
                "    }))\n"
                "elif args[0] == 'fuzz':\n"
                "    if mode == 'fail':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'fuzz', 'outcome': 'failure_found', 'duration_ms': 44,\n"
                "            'data': {\n"
                "                'runs_executed': 5, 'runs_attempted': 7, 'coverage_features': 11, 'run_index': 4,\n"
                "                'reason': 'fuzz bug',\n"
                "                'input': {\n"
                "                    'seed': 99, 'max_preemptions': 3, 'yield_budget': 8,\n"
                "                    'faults': [{'worker': 1, 'site_index': 0, 'kind': 'statement_timeout'}],\n"
                "                    'choice_prefix': [1, 0],\n"
                "                    'preemption_overrides': {'2': 1},\n"
                "                },\n"
                "                'trace_out': '/tmp/f.trace', 'observed_site_count': 6,\n"
                "                'faults_fired': [{'worker': 1, 'site_index': 0, 'kind': 'statement_timeout'}],\n"
                "                'deadlocks': [[1, 2]],\n"
                "                'choices': [{'index': 0, 'worker': 1, 'domain_len': 3, 'value': 2}],\n"
                "                'harness_stdout_tail': 'fz-out', 'harness_stderr_tail': 'fz-err', 'harness_exit_code': 1,\n"
                "                'next_commands': next_cmds,\n"
                "            },\n"
                "            'argv': args, 'cwd': cwd,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'fuzz', 'outcome': 'all_passed', 'duration_ms': 30,\n"
                "        'data': {\n"
                "            'runs_executed': 10, 'runs_attempted': 12, 'corpus_size': 4, 'coverage_features': 15,\n"
                "            'observed_site_count': 0, 'faults_fired': [], 'deadlocks': [], 'choices': [],\n"
                "        },\n"
                "        'argv': args, 'cwd': cwd,\n"
                "    }))\n"
                "elif args[0] == 'shrink':\n"
                "    if mode == 'not_reproduced':\n"
                "        print(json.dumps({\n"
                "            'schema_version': 1, 'command': 'shrink', 'outcome': 'not_reproduced', 'duration_ms': 7,\n"
                "            'data': {'initial_size': 5, 'evaluations': 1},\n"
                "            'argv': args, 'cwd': cwd,\n"
                "        }))\n"
                "        sys.exit(1)\n"
                "    print(json.dumps({\n"
                "        'schema_version': 1, 'command': 'shrink', 'outcome': 'reproduced', 'duration_ms': 25,\n"
                "        'data': {\n"
                "            'initial_size': 8, 'final_size': 2, 'evaluations': 14, 'workers': [1, 2],\n"
                "            'faults': [{'worker': 1, 'site_index': 1, 'kind': 'disconnect'}],\n"
                "            'preemptions': [{'step': 3, 'next_worker': 2}],\n"
                "            'choices': [{'index': 0, 'worker': 1, 'domain_len': 2, 'value': 0}],\n"
                "            'trace_out': '/tmp/min.trace', 'next_commands': next_cmds,\n"
                "        },\n"
                "        'argv': args, 'cwd': cwd,\n"
                "    }))\n",
                encoding="utf-8",
            )
            fake_bin.chmod(0o755)
            upstream = "postgres://postgres@127.0.0.1:5432/db"

            # Explore all_passed with all flags including divergence, extra_args, and cwd.
            exp_ok = explore(
                [sys.executable, "app.py"],
                upstream=upstream,
                reset_sql="TRUNCATE t;",
                max_choice_runs=2,
                max_choice_depth=3,
                max_dpor_runs=16,
                max_preemptions=1,
                max_steps=50,
                divergence="skip_and_continue",
                auto_shrink=True,
                trace_out="/tmp/e.trace",
                binary=str(fake_bin),
                extra_args=("--compact",),
                cwd=cwd_dir,
            )
            self.assertIsInstance(exp_ok, ExploreResult)
            self.assertTrue(exp_ok.ok)
            self.assertEqual(exp_ok.outcome, "all_passed")
            self.assertEqual(exp_ok.duration_ms, 5)
            self.assertEqual(exp_ok.runs_executed, 6)
            self.assertEqual(exp_ok.pruned_branches, 2)
            self.assertEqual(exp_ok.diverged_branches, 1)
            self.assertIsNone(exp_ok.run_index)
            self.assertIsNone(exp_ok.reason)
            self.assertEqual(exp_ok.choices, ())
            self.assertEqual(exp_ok.observed_site_count, 4)
            self.assertEqual(exp_ok.deadlocks, ())
            self.assertEqual(exp_ok.coverage_features, 3)
            self.assertIsNone(exp_ok.next_commands)
            self.assertIsNone(exp_ok.shrunk)
            self.assertEqual(exp_ok.returncode, 0)
            self.assertEqual(exp_ok.raw["cwd"], str(cwd_dir))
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
                    "--divergence",
                    "skip_and_continue",
                    "--auto-shrink",
                    "--trace-out",
                    "/tmp/e.trace",
                    "--compact",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            # Explore domain failure returns ok=False with full typed DTOs.
            exp_fail = explore(
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={"FAKE_MODE": "fail"},
            )
            self.assertFalse(exp_fail.ok)
            self.assertEqual(exp_fail.outcome, "failure_found")
            self.assertEqual(exp_fail.duration_ms, 12)
            self.assertEqual(exp_fail.runs_executed, 3)
            self.assertEqual(exp_fail.run_index, 2)
            self.assertEqual(exp_fail.reason, "lost update")
            self.assertEqual(exp_fail.choices, (ChoiceDecision(index=0, worker=1, domain_len=2, value=1),))
            self.assertEqual(exp_fail.deadlocks, ((1, 2),))
            self.assertEqual(exp_fail.harness_stdout_tail, "out")
            self.assertEqual(exp_fail.harness_stderr_tail, "err")
            self.assertEqual(exp_fail.harness_exit_code, 1)
            self.assertIsInstance(exp_fail.next_commands, NextCommands)
            self.assertEqual(
                exp_fail.shrunk,
                ShrunkSummary(outcome="not_reproduced", initial_size=3, evaluations=1),
            )
            assert exp_fail.shrunk is not None
            self.assertFalse(exp_fail.shrunk.reproduced)
            self.assertEqual(exp_fail.trace_out, "/tmp/e.trace")
            self.assertEqual(exp_fail.returncode, 1)

            # Sweep all_passed with all flags including seed, max_preemptions, yield_budget, sampling, auto_shrink, extra_args, cwd.
            sw_ok = sweep(
                [sys.executable, "app.py"],
                upstream=upstream,
                seed=42,
                max_preemptions=3,
                yield_budget=8,
                fault_kinds=("statement_timeout", "read_only_transaction"),
                site_kinds=("executable_query",),
                workers=(1, WorkerId(2), "w3"),
                fingerprints=("0xdeadbeef",),
                fault_policy="strict",
                sampling="prefix",
                include_tx_control=True,
                max_faults=10,
                auto_shrink=True,
                reset_sql="TRUNCATE t;",
                trace_out="/tmp/s.trace",
                binary=str(fake_bin),
                extra_args=("--compact",),
                cwd=cwd_dir,
            )
            self.assertIsInstance(sw_ok, SweepResult)
            self.assertTrue(sw_ok.ok)
            self.assertEqual(sw_ok.outcome, "all_passed")
            self.assertEqual(sw_ok.faults_tested, 4)
            self.assertIsNone(sw_ok.fault)
            self.assertIsNone(sw_ok.triggered_fault)
            self.assertIsNone(sw_ok.shrunk)
            self.assertEqual(sw_ok.raw["cwd"], str(cwd_dir))
            self.assertEqual(
                sw_ok.raw["argv"],
                [
                    "sweep",
                    "--upstream",
                    upstream,
                    "--seed",
                    "42",
                    "--max-preemptions",
                    "3",
                    "--yield-budget",
                    "8",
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
                    "--worker",
                    "w3",
                    "--fingerprint",
                    "0xdeadbeef",
                    "--fault-policy",
                    "strict",
                    "--sampling",
                    "prefix",
                    "--include-tx-control",
                    "--max-faults",
                    "10",
                    "--auto-shrink",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--trace-out",
                    "/tmp/s.trace",
                    "--compact",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            # Sweep domain failure returns ok=False with snake_case ScheduledFault, TriggeredFault, and ShrunkSummary.
            sw_fail = sweep(
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={"FAKE_MODE": "fail"},
            )
            self.assertFalse(sw_fail.ok)
            self.assertEqual(sw_fail.outcome, "failure_found")
            self.assertEqual(sw_fail.faults_tested, 2)
            self.assertEqual(sw_fail.reason, "dup ledger")
            self.assertEqual(
                sw_fail.fault,
                ScheduledFault(worker=1, site_index=2, kind="ambiguous_commit"),
            )
            self.assertEqual(
                sw_fail.triggered_fault,
                TriggeredFault(
                    worker=1,
                    site_index=2,
                    kind="ambiguous_commit",
                    site_kind="commit_boundary",
                    sql_fingerprint="deadbeef01234567",
                    isolation="read_committed",
                ),
            )
            self.assertEqual(
                sw_fail.faults_fired,
                (ScheduledFault(worker=1, site_index=2, kind="ambiguous_commit"),),
            )
            self.assertEqual(sw_fail.harness_stdout_tail, "sw-out")
            self.assertEqual(sw_fail.harness_stderr_tail, "sw-err")
            self.assertEqual(sw_fail.harness_exit_code, 1)
            self.assertIsInstance(sw_fail.next_commands, NextCommands)
            assert sw_fail.shrunk is not None
            self.assertTrue(sw_fail.shrunk.reproduced)
            self.assertEqual(sw_fail.shrunk.initial_size, 5)
            self.assertEqual(sw_fail.shrunk.final_size, 2)
            self.assertEqual(sw_fail.shrunk.evaluations, 6)
            self.assertEqual(sw_fail.shrunk.workers, (1,))
            self.assertEqual(sw_fail.trace_out, "/tmp/s.trace")
            self.assertEqual(sw_fail.returncode, 1)

            # Fuzz all_passed with all flags including auto_shrink.
            fz_ok = fuzz(
                [sys.executable, "app.py"],
                upstream=upstream,
                seed=7,
                max_iterations=20,
                initial_seeds=2,
                max_faults=3,
                fault_kinds=("statement_timeout",),
                fault_policy="permissive",
                max_preemptions=4,
                yield_budget=16,
                auto_shrink=True,
                reset_sql="TRUNCATE t;",
                trace_out="/tmp/f.trace",
                binary=str(fake_bin),
                extra_args=("--compact",),
                cwd=cwd_dir,
            )
            self.assertIsInstance(fz_ok, FuzzResult)
            self.assertTrue(fz_ok.ok)
            self.assertEqual(fz_ok.outcome, "all_passed")
            self.assertEqual(fz_ok.runs_executed, 10)
            self.assertEqual(fz_ok.runs_attempted, 12)
            self.assertEqual(fz_ok.corpus_size, 4)
            self.assertEqual(fz_ok.coverage_features, 15)
            self.assertIsNone(fz_ok.input)
            self.assertIsNone(fz_ok.shrunk)
            self.assertEqual(fz_ok.raw["cwd"], str(cwd_dir))
            self.assertEqual(
                fz_ok.raw["argv"],
                [
                    "fuzz",
                    "--upstream",
                    upstream,
                    "--seed",
                    "7",
                    "--max-iterations",
                    "20",
                    "--initial-seeds",
                    "2",
                    "--max-faults",
                    "3",
                    "--fault-kind",
                    "statement_timeout",
                    "--fault-policy",
                    "permissive",
                    "--max-preemptions",
                    "4",
                    "--yield-budget",
                    "16",
                    "--auto-shrink",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--trace-out",
                    "/tmp/f.trace",
                    "--compact",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            # Fuzz failure_found parses EvolutionInput.
            fz_fail = fuzz(
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={"FAKE_MODE": "fail"},
            )
            self.assertFalse(fz_fail.ok)
            self.assertEqual(fz_fail.outcome, "failure_found")
            self.assertEqual(fz_fail.coverage_features, 11)
            self.assertEqual(fz_fail.run_index, 4)
            self.assertEqual(fz_fail.reason, "fuzz bug")
            self.assertEqual(
                fz_fail.input,
                EvolutionInput(
                    seed=99,
                    max_preemptions=3,
                    yield_budget=8,
                    faults=(ScheduledFault(worker=1, site_index=0, kind="statement_timeout"),),
                    choice_prefix=(1, 0),
                    preemption_overrides={"2": 1},
                ),
            )
            self.assertEqual(fz_fail.deadlocks, ((1, 2),))
            self.assertEqual(
                fz_fail.choices,
                (ChoiceDecision(index=0, worker=1, domain_len=3, value=2),),
            )
            self.assertIsInstance(fz_fail.next_commands, NextCommands)

            # Shrink reproduced and not_reproduced.
            sh_ok = shrink(
                "/tmp/in.trace",
                [sys.executable, "app.py"],
                upstream=upstream,
                yield_budget=8,
                fault_policy="strict",
                reset_sql="TRUNCATE t;",
                trace_out="/tmp/min.trace",
                binary=str(fake_bin),
                extra_args=("--compact",),
                cwd=cwd_dir,
            )
            self.assertIsInstance(sh_ok, ShrinkResult)
            self.assertTrue(sh_ok.ok)
            self.assertTrue(sh_ok.reproduced)
            self.assertEqual(sh_ok.outcome, "reproduced")
            self.assertEqual(sh_ok.initial_size, 8)
            self.assertEqual(sh_ok.final_size, 2)
            self.assertEqual(sh_ok.evaluations, 14)
            self.assertEqual(sh_ok.workers, (1, 2))
            self.assertEqual(
                sh_ok.faults,
                (ScheduledFault(worker=1, site_index=1, kind="disconnect"),),
            )
            self.assertEqual(
                sh_ok.preemptions,
                (PreemptionPoint(step=3, next_worker=2),),
            )
            self.assertEqual(
                sh_ok.choices,
                (ChoiceDecision(index=0, worker=1, domain_len=2, value=0),),
            )
            self.assertIsInstance(sh_ok.next_commands, NextCommands)
            self.assertEqual(sh_ok.raw["cwd"], str(cwd_dir))
            self.assertEqual(
                sh_ok.raw["argv"],
                [
                    "shrink",
                    "--upstream",
                    upstream,
                    "--yield-budget",
                    "8",
                    "--fault-policy",
                    "strict",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--trace-out",
                    "/tmp/min.trace",
                    "--compact",
                    "/tmp/in.trace",
                    "--",
                    sys.executable,
                    "app.py",
                ],
            )

            sh_nr = shrink(
                "/tmp/in.trace",
                ["app"],
                upstream=upstream,
                binary=str(fake_bin),
                env={"FAKE_MODE": "not_reproduced"},
            )
            self.assertFalse(sh_nr.ok)
            self.assertFalse(sh_nr.reproduced)
            self.assertEqual(sh_nr.outcome, "not_reproduced")
            self.assertEqual(sh_nr.initial_size, 5)
            self.assertIsNone(sh_nr.final_size)
            self.assertEqual(sh_nr.evaluations, 1)

            # Exception hierarchy and error paths.
            self.assertTrue(issubclass(SidecarError, PgsimError))
            self.assertTrue(issubclass(SidecarProtocolError, SidecarError))
            self.assertTrue(issubclass(ProtocolMismatchError, PgsimError))
            self.assertTrue(issubclass(PgsimError, RuntimeError))

            with self.assertRaisesRegex(SidecarProtocolError, "invalid JSON") as json_ctx:
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "invalid_json"},
                )
            self.assertIn("bad-stderr", json_ctx.exception.stderr)

            with self.assertRaisesRegex(SidecarProtocolError, "must be an object"):
                sweep(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "non_object"},
                )
            with self.assertRaisesRegex(SidecarError, "timed out"):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "timeout"},
                    timeout=0.1,
                )
            with self.assertRaisesRegex(SidecarError, "failed to execute"):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(Path(tmp) / "does-not-exist"),
                )
            with self.assertRaises(ProtocolMismatchError) as v2_ctx:
                fuzz(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "schema_v2"},
                )
            self.assertEqual(v2_ctx.exception.server_version, 2)
            self.assertEqual(v2_ctx.exception.expected_version, 1)

            with self.assertRaisesRegex(SidecarProtocolError, "schema_version"):
                shrink(
                    "/tmp/in.trace",
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "schema_bool"},
                )
            with self.assertRaisesRegex(SidecarError, "bad_args.*boom") as err_ctx:
                fuzz(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "error_env"},
                )
            self.assertIn("cli-err-tail", err_ctx.exception.stderr)

            with self.assertRaisesRegex(SidecarProtocolError, "sql_fingerprint"):
                sweep(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "bad_fp"},
                )
            with self.assertRaises(SidecarProtocolError):
                explore(
                    ["app"],
                    upstream=upstream,
                    binary=str(fake_bin),
                    env={"FAKE_MODE": "missing_required"},
                )

            # Direct DTO validation (16-char lowercase hex sql_fingerprint).
            tf = TriggeredFault(
                worker=0,
                site_index=1,
                kind="statement_timeout",
                sql_fingerprint="0123456789abcdef",
            )
            self.assertEqual(tf.sql_fingerprint, "0123456789abcdef")
            for bad_fp in (
                "",
                "0123456789abcde",
                "0123456789abcdef0",
                "0123456789ABCDEF",
                "0x0123456789abcdef",
                "0123456789abcdef\n",
                "zzzzzzzzzzzzzzzz",
            ):
                with self.subTest(bad_fp=bad_fp):
                    with self.assertRaises(ValueError):
                        TriggeredFault(
                            worker=0,
                            site_index=1,
                            kind="statement_timeout",
                            sql_fingerprint=bad_fp,
                        )

            # Runner input validation.
            with self.assertRaises(ValueError):
                explore([], upstream=upstream, binary=str(fake_bin))
            with self.assertRaises(TypeError):
                sweep("app", upstream=upstream, binary=str(fake_bin))  # type: ignore[arg-type]
            with self.assertRaisesRegex(ValueError, "--"):
                explore(["app"], upstream=upstream, binary=str(fake_bin), extra_args=("--",))
            with self.assertRaisesRegex(ValueError, "--"):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), extra_args=("--foo", "--"))
            with self.assertRaisesRegex(ValueError, "--"):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), extra_args=("--",))
            with self.assertRaisesRegex(ValueError, "--"):
                shrink("/tmp/in.trace", ["app"], upstream=upstream, binary=str(fake_bin), extra_args=("--",))
            with self.assertRaises(ValueError):
                explore(["app"], upstream=upstream, binary=str(fake_bin), divergence="bogus")  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), sampling="random")  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), yield_budget=0)
            with self.assertRaises(ValueError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), max_iterations=0)
            with self.assertRaises(ValueError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), yield_budget=0)
            with self.assertRaises(ValueError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), max_faults=-1)
            with self.assertRaises(ValueError):
                shrink("", ["app"], upstream=upstream, binary=str(fake_bin))
            with self.assertRaises(ValueError):
                shrink("/tmp/in.trace", ["app"], upstream=upstream, binary=str(fake_bin), yield_budget=0)
            with self.assertRaises(TypeError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), max_iterations=True)
            with self.assertRaises(ValueError):
                explore(["app"], upstream=upstream, binary=str(fake_bin), timeout=float("nan"))

            # Strict DTO enum validation (snake_case only).
            with self.assertRaises(ValueError):
                ScheduledFault(worker=1, site_index=0, kind="AmbiguousCommit")
            with self.assertRaises(ValueError):
                TriggeredFault(worker=1, site_index=0, kind="AmbiguousCommit")
            with self.assertRaises(ValueError):
                TriggeredFault(worker=1, site_index=0, kind="disconnect", site_kind="CommitBoundary")
            with self.assertRaises(ValueError):
                TriggeredFault(worker=1, site_index=0, kind="disconnect", isolation="ReadCommitted")

            # Strict input validation for enums, whitespace workers, empty trace_out, whitespace trace_path.
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), fault_kinds=("AmbiguousCommit",))
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), site_kinds=("CommitBoundary",))
            with self.assertRaises(ValueError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), fault_kinds=("BogusKind",))
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), workers=("   ",))
            with self.assertRaises(ValueError):
                explore(["app"], upstream=upstream, binary=str(fake_bin), trace_out="")
            with self.assertRaises(ValueError):
                sweep(["app"], upstream=upstream, binary=str(fake_bin), trace_out="  ")
            with self.assertRaises(ValueError):
                fuzz(["app"], upstream=upstream, binary=str(fake_bin), trace_out="")
            with self.assertRaises(ValueError):
                shrink("/tmp/in.trace", ["app"], upstream=upstream, binary=str(fake_bin), trace_out="")
            with self.assertRaises(ValueError):
                shrink("   ", ["app"], upstream=upstream, binary=str(fake_bin))
            with self.assertRaises(ValueError):
                ProxySidecar.replay("", upstream=upstream, binary=str(fake_bin))
            with self.assertRaises(ValueError):
                ProxySidecar.replay("   ", upstream=upstream, binary=str(fake_bin))

            # Explicit JSON null, extra nested keys, PascalCase enums, and outcome mismatches are rejected.
            def _make_payload_bin(name: str, payload: dict[str, object], exit_code: int = 0) -> Path:
                p = Path(tmp) / f"{name}.py"
                p.write_text(
                    f"#!{sys.executable}\nimport json, sys\nprint(json.dumps({payload!r}))\nsys.exit({exit_code})\n",
                    encoding="utf-8",
                )
                p.chmod(0o755)
                return p

            bad_json_cases = [
                (
                    "exp_missing_data",
                    lambda b: explore(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "explore", "outcome": "all_passed",
                        "duration_ms": 1,
                    },
                ),
                (
                    "exp_unexpected_outcome",
                    lambda b: explore(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "explore", "outcome": "bogus",
                        "duration_ms": 1, "data": {},
                    },
                ),
                (
                    "exp_null_pruned",
                    lambda b: explore(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "explore", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "runs_executed": 0, "pruned_branches": None, "choices": [],
                            "observed_site_count": 0, "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "exp_choice_extra_key",
                    lambda b: explore(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "explore", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "runs_executed": 0,
                            "choices": [{"index": 0, "worker": 1, "domain_len": 2, "value": 0, "extra": 1}],
                            "observed_site_count": 0, "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "exp_choice_old_domain_key",
                    lambda b: explore(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "explore", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "runs_executed": 0,
                            "choices": [{"index": 0, "worker": 1, "domain": 2, "value": 0}],
                            "observed_site_count": 0, "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "sw_null_fp",
                    lambda b: sweep(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "sweep", "outcome": "failure_found",
                        "duration_ms": 1,
                        "data": {
                            "faults_tested": 1,
                            "triggered_fault": {"worker": 1, "site_index": 0, "kind": "disconnect", "sql_fingerprint": None},
                            "observed_site_count": 1, "faults_fired": [], "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "sw_null_fault",
                    lambda b: sweep(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "sweep", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "faults_tested": 0, "fault": None, "observed_site_count": 0,
                            "faults_fired": [], "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "sw_null_triggered",
                    lambda b: sweep(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "sweep", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "faults_tested": 0, "triggered_fault": None, "observed_site_count": 0,
                            "faults_fired": [], "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "sw_null_reason",
                    lambda b: sweep(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "sweep", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "faults_tested": 0, "reason": None, "observed_site_count": 0,
                            "faults_fired": [], "deadlocks": [], "coverage_features": 0,
                        },
                    },
                ),
                (
                    "fz_old_total_features",
                    lambda b: fuzz(["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "fuzz", "outcome": "all_passed",
                        "duration_ms": 1,
                        "data": {
                            "runs_executed": 0, "runs_attempted": 0, "total_features": 0,
                            "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "choices": [],
                        },
                    },
                ),
                (
                    "sh_repro_missing_final_size",
                    lambda b: shrink("/tmp/in.trace", ["app"], upstream=upstream, binary=str(b)),
                    {
                        "schema_version": 1, "command": "shrink", "outcome": "reproduced",
                        "duration_ms": 1,
                        "data": {
                            "initial_size": 1, "evaluations": 1, "workers": [],
                            "faults": [], "preemptions": [], "choices": [],
                        },
                    },
                ),
            ]
            for case_name, fn, payload in bad_json_cases:
                with self.subTest(case=case_name):
                    b = _make_payload_bin(case_name, payload)
                    with self.assertRaises(SidecarProtocolError):
                        fn(b)


class ParseDontValidateRefactorTests(unittest.TestCase):
    def test_new_proof_carrying_types_and_enums(self) -> None:
        # ListenAddress permits port 0..=65535 and normalizes IPv6 brackets.
        la = ListenAddress.parse("127.0.0.1:0")
        self.assertEqual((la.host, la.port), ("127.0.0.1", 0))
        self.assertEqual(la.format_authority(), "127.0.0.1:0")
        self.assertEqual(ListenAddress.parse("[::1]:0").format_authority(), "[::1]:0")
        for bad_listen in ("", "127.0.0.1", "127.0.0.1:65536", "[::1:0"):
            with self.subTest(bad_listen=bad_listen):
                with self.assertRaises(ValueError):
                    ListenAddress.parse(bad_listen)

        # SqlFingerprint strict vs CLI parsing.
        fp = SqlFingerprint.parse("0123456789abcdef")
        self.assertEqual(str(fp), "0123456789abcdef")
        self.assertIs(SqlFingerprint.coerce(fp), fp)
        self.assertEqual(SqlFingerprint.parse_cli("0xdeadbeef").value, "00000000deadbeef")
        for bad_fp in ("", "0xdeadbeef", "0123456789ABCDEF", "0123456789abcde", "zzzzzzzzzzzzzzzz"):
            with self.subTest(bad_fp=bad_fp):
                with self.assertRaises(ValueError):
                    SqlFingerprint.parse(bad_fp)
        for bad_cli_fp in ("", "   ", "0xnot_hex", "0x", "1" * 17, "0xdeadbeef\n"):
            with self.subTest(bad_cli_fp=bad_cli_fp):
                with self.assertRaises(ValueError):
                    SqlFingerprint.parse_cli(bad_cli_fp)

        # WorkerId.parse_cli accepts numeric and w-prefixed u32 IDs only.
        self.assertEqual(WorkerId.parse_cli("w3"), WorkerId(3))
        self.assertEqual(WorkerId.parse_cli(4), WorkerId(4))
        for bad_wid in ("", "   ", "w", "abc", "-1", "w-1", "w4294967296", "w3\n"):
            with self.subTest(bad_wid=bad_wid):
                with self.assertRaises(ValueError):
                    WorkerId.parse_cli(bad_wid)

        # Parsed protocol enums preserve str equality and reject unknown values.
        for enum_cls, valid in (
            (FaultKind, "ambiguous_commit"),
            (SiteKind, "commit_boundary"),
            (IsolationLevel, "read_committed"),
            (SamplingStrategy, "prefix"),
            (ExploreDivergence, "skip_and_continue"),
            (FaultPolicy, "strict"),
            (DivergenceMode, "fallback"),
        ):
            parsed = enum_cls.coerce(valid)
            self.assertEqual(parsed, valid)
            self.assertEqual(str(parsed), valid)
            self.assertIs(enum_cls.coerce(parsed), parsed)
            with self.assertRaises(ValueError):
                enum_cls.parse("invalid_value")

        # NonEmptyCommand rejects raw strings, empty sequences, empty entries, and non-str items.
        cmd = NonEmptyCommand.parse(["python3", "app.py"])
        self.assertEqual(cmd.parts, ("python3", "app.py"))
        self.assertIs(NonEmptyCommand.coerce(cmd), cmd)
        with self.assertRaises(TypeError):
            NonEmptyCommand.parse("python3")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            NonEmptyCommand.parse([123])  # type: ignore[list-item]
        with self.assertRaises(ValueError):
            NonEmptyCommand.parse([])
        with self.assertRaises(ValueError):
            NonEmptyCommand.parse(["python3", ""])

    def test_sidecar_config_discriminated_mode_rejects_illegal_states(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        proxy_cfg = SidecarConfig.create(upstream, binary="/usr/bin/pgsim", seed=7)
        self.assertIsInstance(proxy_cfg.mode, ProxyMode)
        self.assertIsInstance(proxy_cfg.listen, ListenAddress)
        self.assertIsInstance(proxy_cfg.rpc_listen, ListenAddress)

        replay_cfg = SidecarConfig.create(
            upstream,
            binary="/usr/bin/pgsim",
            replay_trace="/tmp/run.trace",
            divergence="fallback",
        )
        self.assertIsInstance(replay_cfg.mode, ReplayMode)
        self.assertIsInstance(replay_cfg.mode, SidecarMode)

        # Illegal cross-mode combinations rejected at construction time.
        for bad_kwargs in (
            {"replay_trace": "/tmp/run.trace", "seed": 1},
            {"replay_trace": "/tmp/run.trace", "max_preemptions": 1},
            {"replay_trace": "/tmp/run.trace", "yield_budget": 1},
            {"replay_trace": "/tmp/run.trace", "faults": ("1:0:disconnect",)},
            {"divergence": "strict"},
            {"listen": "not-an-addr"},
            {"rpc_listen": "127.0.0.1:99999"},
        ):
            with self.subTest(bad_kwargs=bad_kwargs):
                with self.assertRaises(ValueError):
                    SidecarConfig.create(upstream, binary="/usr/bin/pgsim", **bad_kwargs)  # type: ignore[arg-type]

        # _protocol module must stay strictly sans-IO (no binary resolution import).
        import pgsim._protocol as proto_mod

        self.assertNotIn("resolve_binary", vars(proto_mod))
        self.assertNotIn("SidecarConfig", vars(proto_mod))

    def test_runner_sweep_validation_and_result_immutability(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        for bad_fp in ("0xnot_hex", "zzzz", "", "   "):
            with self.subTest(bad_fp=bad_fp):
                with self.assertRaises(ValueError):
                    sweep(["app"], upstream=upstream, binary="/usr/bin/pgsim", fingerprints=(bad_fp,))

        for bad_worker in ("abc", "-1", "w", "w-2", "   "):
            with self.subTest(bad_worker=bad_worker):
                with self.assertRaises(ValueError):
                    sweep(["app"], upstream=upstream, binary="/usr/bin/pgsim", workers=(bad_worker,))

        # NonEmptyCommand rejects non-str entries in runner entry points.
        with self.assertRaises(TypeError):
            explore([123], upstream=upstream, binary="/usr/bin/pgsim")  # type: ignore[list-item]

        # EvolutionInput.preemption_overrides is immutable.
        evo = EvolutionInput(
            seed=1,
            max_preemptions=2,
            yield_budget=4,
            faults=(),
            choice_prefix=(),
            preemption_overrides={"2": 1},
        )
        with self.assertRaises(TypeError):
            evo.preemption_overrides["3"] = 2  # type: ignore[index]

        # Result raw mapping is immutable and ok flag invariants are enforced.
        exp_res = ExploreResult(
            ok=True,
            outcome="all_passed",
            duration_ms=1,
            runs_executed=1,
            pruned_branches=None,
            diverged_branches=None,
            run_index=None,
            reason=None,
            choices=(),
            trace_out=None,
            observed_site_count=0,
            deadlocks=(),
            coverage_features=0,
            harness_stdout_tail=None,
            harness_stderr_tail=None,
            harness_exit_code=None,
            next_commands=None,
            returncode=0,
            stderr="",
            raw={"k": "v"},
        )
        with self.assertRaises(TypeError):
            exp_res.raw["k"] = "mutated"  # type: ignore[index]

        with self.assertRaises(ValueError):
            ExploreResult(
                ok=True,
                outcome="failure_found",
                duration_ms=1,
                runs_executed=1,
                pruned_branches=None,
                diverged_branches=None,
                run_index=None,
                reason=None,
                choices=(),
                trace_out=None,
                observed_site_count=0,
                deadlocks=(),
                coverage_features=0,
                harness_stdout_tail=None,
                harness_stderr_tail=None,
                harness_exit_code=None,
                next_commands=None,
                returncode=1,
                stderr="",
                raw={},
            )

    def test_red_team_validation_hardening(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        with self.assertRaises(TypeError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", faults="abc")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", faults=b"abc")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", extra_args="--foo")  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", extra_args=(123,))  # type: ignore[arg-type]
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", extra_args=("--",))
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", trace_out="   ")
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", trace_out="")
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", faults=("",))
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", faults=("bad-spec",))
        cfg = SidecarConfig.create(
            upstream, binary="/usr/bin/pgsim", faults=("w1:0:disconnect", "2:1:ambiguous_commit")
        )
        self.assertIn("--fault", cfg.build_command())
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", seed=-1)
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", seed=2**64)
        with self.assertRaises(ValueError):
            SidecarConfig.create(upstream, binary="/usr/bin/pgsim", max_preemptions=2**32)
        with self.assertRaises(ValueError):
            sweep(["app"], upstream=upstream, binary="/usr/bin/pgsim", seed=2**64)
        with self.assertRaises(ValueError):
            fuzz(["app"], upstream=upstream, binary="/usr/bin/pgsim", seed=2**64)
        with self.assertRaises(ValueError):
            ChoiceDecision(index=0, worker=1, domain_len=2, value=2)
        with self.assertRaises(ValueError):
            ChoiceDecision(index=0, worker=1, domain_len=2, value=5)
        with self.assertRaises(ValueError):
            ActiveWorkers.parse("01")
        with self.assertRaises(ValueError):
            WorkerId.parse_cli("w01")
        with self.assertRaises(ValueError):
            HostPort.parse("127.0.0.1:05432")
        self.assertIsInstance(
            ScheduledFault(worker=1, site_index=0, kind="disconnect").kind, FaultKind
        )
        tf = TriggeredFault(
            worker=1,
            site_index=0,
            kind="statement_timeout",
            site_kind="executable_query",
            isolation="serializable",
        )
        self.assertIsInstance(tf.kind, FaultKind)
        self.assertIsInstance(tf.site_kind, SiteKind)
        self.assertIsInstance(tf.isolation, IsolationLevel)

    def test_trimmed_public_exports_and_cli_envelopes_vectors(self) -> None:
        import pgsim
        import pgsim.protocol as protocol_mod
        import pgsim.sidecar as sidecar_mod

        self.assertEqual(len(pgsim.__all__), 44)
        self.assertIn("AttributionMode", pgsim.__all__)
        self.assertIs(pgsim.AttributionMode, AttributionMode)
        self.assertIn("ExternalFault", pgsim.__all__)
        self.assertIs(pgsim.ExternalFault, ExternalFault)
        self.assertIn("UpstreamTlsMode", pgsim.__all__)
        self.assertIs(pgsim.UpstreamTlsMode, UpstreamTlsMode)
        self.assertIn("UpstreamTlsMode", sidecar_mod.__all__)
        self.assertIs(sidecar_mod.UpstreamTlsMode, UpstreamTlsMode)
        self.assertIn("MIN_SIM_TIMESTAMP_MICROS", pgsim.__all__)
        self.assertIn("MAX_SIM_TIMESTAMP_MICROS", pgsim.__all__)
        self.assertIn("VIRTUAL_CLOCK_SEARCH_PATH_SQL", pgsim.__all__)
        self.assertIn("ExploreDivergence", pgsim.__all__)
        self.assertNotIn("encode_request_line", pgsim.__all__)
        self.assertNotIn("WorkerId", pgsim.__all__)
        self.assertNotIn("SweepSampling", pgsim.__all__)
        self.assertIn("ShrunkSummary", pgsim.__all__)
        self.assertIn("replay", pgsim.__all__)
        self.assertIn("ReplayResult", pgsim.__all__)
        self.assertIn("verify", pgsim.__all__)
        self.assertIn("VerifyResult", pgsim.__all__)
        self.assertIn("VerifyEntryResult", pgsim.__all__)
        self.assertIn("VerifyTraceStatus", pgsim.__all__)
        self.assertIn("encode_request_line", protocol_mod.__all__)
        self.assertIn("WorkerId", protocol_mod.__all__)
        self.assertIn("AttributionMode", protocol_mod.__all__)
        self.assertIn("AttributionModeInput", protocol_mod.__all__)
        self.assertIn("UpstreamTlsMode", protocol_mod.__all__)
        self.assertIn("UpstreamTlsModeInput", protocol_mod.__all__)
        self.assertIn("ExternalFault", protocol_mod.__all__)
        self.assertIn("EffectLabel", protocol_mod.__all__)
        self.assertIn("MAX_EFFECT_LABEL_BYTES", protocol_mod.__all__)
        self.assertIn("ExternalStepRequest", protocol_mod.__all__)
        self.assertIn("ExternalStepResponse", protocol_mod.__all__)
        self.assertIn("expect_external_step", protocol_mod.__all__)
        self.assertIn("validate_effect_label", protocol_mod.__all__)

        doc = json.loads((VECTORS_DIR / "cli-envelopes.json").read_text(encoding="utf-8"))
        for ev in doc["server_events"]:
            with self.subTest(server_event=ev["name"]):
                parsed = parse_sidecar_event_line(
                    (json.dumps(ev["payload"]) + "\n").encode("utf-8"),
                    DEFAULT_MAX_LINE_BYTES,
                )
                self.assertIsNotNone(parsed)

        envelopes = {entry["name"]: entry["payload"] for entry in doc["envelopes"]}
        with tempfile.TemporaryDirectory() as tmp:
            def _run_vector(name: str, exit_code: int, fn: Callable[[str], Any]) -> Any:
                script = Path(tmp) / f"{name}.py"
                script.write_text(
                    f"#!{sys.executable}\nimport json, sys\n"
                    f"print(json.dumps({envelopes[name]!r}))\n"
                    f"sys.exit({exit_code})\n",
                    encoding="utf-8",
                )
                script.chmod(0o755)
                return fn(str(script))

            upstream = "postgres://postgres@127.0.0.1:5432/db"
            sw_ok = _run_vector("sweep_all_passed", 0, lambda b: sweep(["app"], upstream=upstream, binary=b))
            self.assertTrue(sw_ok.ok)
            self.assertEqual(sw_ok.outcome, "all_passed")

            sw_base = _run_vector("sweep_baseline_failed", 1, lambda b: sweep(["app"], upstream=upstream, binary=b))
            self.assertFalse(sw_base.ok)
            self.assertEqual(sw_base.outcome, "baseline_failed")

            sw_fail = _run_vector("sweep_failure_found_with_shrunk", 1, lambda b: sweep(["app"], upstream=upstream, binary=b))
            self.assertFalse(sw_fail.ok)
            assert sw_fail.shrunk is not None
            self.assertTrue(sw_fail.shrunk.reproduced)
            self.assertEqual(sw_fail.shrunk.final_size, 2)

            sh_ok = _run_vector("shrink_reproduced", 0, lambda b: shrink("/tmp/x.trace", ["app"], upstream=upstream, binary=b))
            self.assertTrue(sh_ok.ok)
            self.assertTrue(sh_ok.reproduced)
            self.assertEqual(sh_ok.choices[0].domain_len, 4)

            sh_nr = _run_vector("shrink_not_reproduced", 1, lambda b: shrink("/tmp/x.trace", ["app"], upstream=upstream, binary=b))
            self.assertFalse(sh_nr.ok)
            self.assertFalse(sh_nr.reproduced)
            self.assertIsNone(sh_nr.final_size)

            rp_ok = _run_vector("replay_passed", 0, lambda b: replay("/tmp/x.trace", ["app"], upstream=upstream, binary=b))
            self.assertIsInstance(rp_ok, ReplayResult)
            self.assertTrue(rp_ok.ok)
            self.assertEqual(rp_ok.outcome, "passed")
            self.assertIsNone(rp_ok.reason)
            self.assertEqual(rp_ok.observed_site_count, 3)
            self.assertEqual(rp_ok.faults_fired, ())
            self.assertEqual(rp_ok.deadlocks, ())
            self.assertEqual(len(rp_ok.choices), 1)
            self.assertEqual(rp_ok.choices[0].domain_len, 2)
            self.assertEqual(rp_ok.coverage_features, 5)
            self.assertIsNone(rp_ok.trace_out)
            self.assertIsNone(rp_ok.next_commands)
            self.assertIsNone(rp_ok.harness_exit_code)

            rp_fail = _run_vector("replay_failed", 1, lambda b: replay("/tmp/x.trace", ["app"], upstream=upstream, binary=b))
            self.assertIsInstance(rp_fail, ReplayResult)
            self.assertFalse(rp_fail.ok)
            self.assertEqual(rp_fail.outcome, "failed")
            self.assertEqual(rp_fail.reason, "exit status exit status: 1: invariant violated")
            self.assertEqual(rp_fail.observed_site_count, 4)
            self.assertEqual(len(rp_fail.faults_fired), 1)
            self.assertEqual(rp_fail.faults_fired[0].site_index, 3)
            self.assertEqual(rp_fail.coverage_features, 7)
            self.assertEqual(rp_fail.harness_stdout_tail, "out\n")
            self.assertEqual(rp_fail.harness_stderr_tail, "invariant violated\n")
            self.assertEqual(rp_fail.harness_exit_code, 1)
            self.assertEqual(rp_fail.trace_out, "replayed.trace")
            assert rp_fail.next_commands is not None
            self.assertEqual(rp_fail.next_commands.inspect, "pgsim inspect replayed.trace")

            exp_ok = _run_vector("explore_all_passed", 0, lambda b: explore(["app"], upstream=upstream, binary=b))
            self.assertTrue(exp_ok.ok)

            exp_fail = _run_vector("explore_failure_found", 1, lambda b: explore(["app"], upstream=upstream, binary=b))
            self.assertFalse(exp_fail.ok)
            self.assertEqual(exp_fail.choices[0].domain_len, 2)
            assert exp_fail.shrunk is not None

            vf_ok = _run_vector("verify_passed", 0, lambda b: verify("./traces", ["app"], upstream=upstream, binary=b))
            self.assertIsInstance(vf_ok, VerifyResult)
            self.assertTrue(vf_ok.ok)
            self.assertEqual(vf_ok.outcome, "passed")
            self.assertEqual(vf_ok.traces_replayed, 1)
            self.assertEqual(vf_ok.passed_count, 1)
            self.assertEqual(vf_ok.failed_count, 0)
            self.assertEqual(len(vf_ok.results), 1)
            self.assertIsInstance(vf_ok.results[0], VerifyEntryResult)
            self.assertTrue(vf_ok.results[0].ok)
            self.assertEqual(vf_ok.results[0].name, "01-deadlock.trace")
            self.assertEqual(vf_ok.results[0].coverage_features, 6)

            vf_fail = _run_vector("verify_failed", 1, lambda b: verify("./traces", ["app"], upstream=upstream, binary=b))
            self.assertIsInstance(vf_fail, VerifyResult)
            self.assertFalse(vf_fail.ok)
            self.assertEqual(vf_fail.outcome, "failed")
            self.assertEqual(vf_fail.traces_replayed, 2)
            self.assertEqual(vf_fail.passed_count, 1)
            self.assertEqual(vf_fail.failed_count, 1)
            self.assertTrue(vf_fail.results[0].ok)
            self.assertFalse(vf_fail.results[1].ok)
            self.assertEqual(vf_fail.results[1].status, "failed")
            self.assertEqual(vf_fail.results[1].deadlocks, ((1, 2),))
            self.assertEqual(vf_fail.results[1].harness_exit_code, 1)
            self.assertEqual(vf_fail.results[1].harness_stderr_tail, "invariant violated\n")
            self.assertFalse(exp_fail.shrunk.reproduced)

            fz_ok = _run_vector("fuzz_all_passed", 0, lambda b: fuzz(["app"], upstream=upstream, binary=b))
            self.assertTrue(fz_ok.ok)
            self.assertEqual(fz_ok.coverage_features, 42)

            fz_fail = _run_vector("fuzz_failure_found", 1, lambda b: fuzz(["app"], upstream=upstream, binary=b))
            self.assertFalse(fz_fail.ok)
            self.assertEqual(fz_fail.coverage_features, 19)
            self.assertEqual(fz_fail.choices[0].domain_len, 2)

            from pgsim._runner_decode import _extract_envelope_data
            from pgsim.errors import SidecarError

            with self.assertRaises(SidecarError) as err_ctx:
                _extract_envelope_data(
                    envelopes["error_invalid_trace"],
                    expected_command="inspect",
                    valid_outcomes=frozenset({"ok"}),
                    returncode=2,
                    stderr="",
                )
            self.assertIn("invalid_trace", str(err_ctx.exception))
            self.assertIn("expected value at line 1 column 1", str(err_ctx.exception))


class SegmentBRegressionTests(unittest.TestCase):
    def test_url_parse_errors_redact_credentials(self) -> None:
        from pgsim.types import PostgresEndpoint, _redact_url_credentials

        cases = [
            ("postgres://alice:topsecret@127.0.0.1:99999/db", "topsecret"),
            ("postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "pw1"),
            ("postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "qpass"),
            ("postgres://alice:pw1@127.0.0.1:bad/db?sslmode=disable&password=qpass&sslpassword=spass", "spass"),
            ("postgres://alice:pa/ss?w=1@127.0.0.1:99999/db", "pa/ss?w=1"),
            ("postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "pa/ss"),
            ("postgres://alice:pa/ss@127.0.0.1:bad/db?Password=CapSecret", "CapSecret"),
            ("postgres:/alice:noscheme_pw@127.0.0.1:5432/db", "noscheme_pw"),
            ("alice:bare_pw@127.0.0.1:5432/db", "bare_pw"),
            ("host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "kv_secret"),
            ("host=127.0.0.1 user=alice password=kv_secret sslpassword='ssl secret'", "ssl secret"),
        ]
        for raw, secret in cases:
            with self.subTest(raw=raw, secret=secret):
                redacted = _redact_url_credentials(raw)
                self.assertNotIn(secret, redacted)
                with self.assertRaises(ValueError) as ctx:
                    PostgresEndpoint.parse(raw)
                self.assertNotIn(secret, str(ctx.exception))

        # Benign URL without credentials stays intact.
        self.assertEqual(
            _redact_url_credentials("postgres://127.0.0.1:5432/db?sslmode=disable"),
            "postgres://127.0.0.1:5432/db?sslmode=disable",
        )

    def test_runner_timeout_redacts_upstream_and_reaps_process_group(self) -> None:
        from pgsim._runner_exec import _redact_command, _run_cli_json
        from pgsim.errors import SidecarError

        sanitized = _redact_command(
            [
                "pgsim",
                "sweep",
                "--upstream",
                "postgres://alice:u_secret@127.0.0.1:5432/db?sslpassword=q_ssl",
                "--upstream=postgres://bob:eq_secret@127.0.0.1:5432/db?password=q_eq",
                "--extra",
                "host=127.0.0.1 password=kv_extra",
                "--spaced",
                "password = spaced_secret",
                "--quoted-ssl",
                'sslpassword = "quoted_ssl_secret"',
            ]
        )
        joined = " ".join(sanitized)
        for secret in (
            "u_secret",
            "q_ssl",
            "eq_secret",
            "q_eq",
            "kv_extra",
            "spaced_secret",
            "quoted_ssl_secret",
        ):
            self.assertNotIn(secret, joined)

        with tempfile.TemporaryDirectory() as tmp:
            pid_file = Path(tmp) / "grandchild.pid"
            script = Path(tmp) / "hang_with_grandchild.sh"
            script.write_text(
                "#!/bin/sh\n"
                "(sleep 30) &\n"
                f'echo "$!" > "{pid_file}"\n'
                "sleep 30\n",
                encoding="utf-8",
            )
            script.chmod(0o755)
            upstream = "postgres://alice:cli_secret@127.0.0.1:5432/db?password=cli_qpass"
            start = time.monotonic()
            try:
                with self.assertRaises(SidecarError) as ctx:
                    _run_cli_json(
                        [str(script), "explore", "--upstream", upstream],
                        env=None,
                        cwd=None,
                        timeout=0.3,
                    )
                elapsed = time.monotonic() - start
                self.assertLess(elapsed, 4.5)
                self.assertNotIn("cli_secret", str(ctx.exception))
                self.assertNotIn("cli_qpass", str(ctx.exception))
                self.assertTrue(pid_file.exists())
                gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
                # Wait briefly for OS reaping of grandchild killed via killpg.
                alive = True
                for _ in range(20):
                    try:
                        os.kill(gc_pid, 0)
                    except ProcessLookupError:
                        alive = False
                        break
                    time.sleep(0.05)
                self.assertFalse(alive, f"grandchild pid {gc_pid} still alive after timeout")
            finally:
                if pid_file.exists():
                    try:
                        gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
                        os.kill(gc_pid, 9)
                    except (ValueError, ProcessLookupError):
                        pass

    def test_sync_sidecar_oversized_stdout_discards_until_newline_and_aborts_rpc(self) -> None:
        from pgsim import _sidecar_sync
        from pgsim._sidecar_sync import ProxySidecar
        from pgsim.errors import SidecarProtocolError

        class _FakeRpc:
            def __init__(self) -> None:
                self.aborted = False

            def _abort(self) -> None:
                self.aborted = True

        # Build a sidecar instance without launching a subprocess.
        sc = object.__new__(ProxySidecar)
        sc._state_lock = threading.Lock()
        sc._last_error = None
        sc._completed_event = None
        sc._ready_queue = __import__("queue").Queue()
        fake_rpc = _FakeRpc()
        sc._active_rpc = fake_rpc

        ready_line = (
            json.dumps(
                {
                    "schema_version": 1,
                    "event": "ready",
                    "protocol_version": 1,
                    "pgsim_version": "0.1.0-dev",
                    "proxy_listen": "127.0.0.1:5000",
                    "rpc_listen": "127.0.0.1:5001",
                },
                separators=(",", ":"),
            )
            + "\n"
        ).encode("utf-8")

        fake_completed = (
            '{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],'
            '"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":999,"duration_ms":1}\n'
        ).encode("utf-8")
        real_err = (
            '{"schema_version":1,"event":"error","error":{"code":"after_discard","message":"ok"}}\n'
        ).encode("utf-8")

        # Oversized line has a fake completed event embedded before the real '\n'.
        overlong = b"x" * 200 + fake_completed[:-1] + b"\n"
        r_fd, w_fd = os.pipe()
        with os.fdopen(r_fd, "rb", buffering=0) as reader, os.fdopen(w_fd, "wb", buffering=0) as writer:
            with patch.object(_sidecar_sync, "DEFAULT_MAX_LINE_BYTES", 160):
                t = threading.Thread(target=sc._drain_stdout, args=(reader,), daemon=True)
                t.start()
                writer.write(ready_line)
                ready_item = sc._ready_queue.get(timeout=2.0)
                self.assertEqual(ready_item.proxy_endpoint.port, 5000)
                writer.write(overlong)
                writer.write(real_err)
                writer.close()
                t.join(timeout=2.0)

        self.assertIsNone(sc._completed_event, "fake embedded completed event must be discarded")
        self.assertIsInstance(sc._last_error, SidecarProtocolError)
        self.assertTrue(fake_rpc.aborted, "active RPC must be aborted on oversized stdout line")

        # Post-ready malformed JSON must also abort active RPC.
        sc2 = object.__new__(ProxySidecar)
        sc2._state_lock = threading.Lock()
        sc2._last_error = None
        sc2._completed_event = None
        sc2._ready_queue = __import__("queue").Queue()
        fake_rpc2 = _FakeRpc()
        sc2._active_rpc = fake_rpc2
        r_fd2, w_fd2 = os.pipe()
        with os.fdopen(r_fd2, "rb", buffering=0) as reader2, os.fdopen(w_fd2, "wb", buffering=0) as writer2:
            t2 = threading.Thread(target=sc2._drain_stdout, args=(reader2,), daemon=True)
            t2.start()
            writer2.write(ready_line)
            sc2._ready_queue.get(timeout=2.0)
            writer2.write(b"{not-valid-json\n")
            writer2.close()
            t2.join(timeout=2.0)
        self.assertIsInstance(sc2._last_error, SidecarProtocolError)
        self.assertTrue(fake_rpc2.aborted, "active RPC must be aborted on post-ready protocol error")

    def test_async_sidecar_oversized_drain_and_rpc_connect_timeout_message(self) -> None:
        from pgsim import _sidecar_async
        from pgsim._sidecar_async import AsyncProxySidecar
        from pgsim._sidecar_common import SidecarConfig
        from pgsim.errors import SidecarProtocolError

        async def _run_oversized() -> None:
            class _FakeRpc:
                def __init__(self) -> None:
                    self.aborted = False

                def _abort(self) -> None:
                    self.aborted = True

            class _FakeProc:
                def __init__(self, stdout: asyncio.StreamReader, stderr: asyncio.StreamReader) -> None:
                    self.stdout = stdout
                    self.stderr = stderr
                    self.returncode: int | None = 0

                async def wait(self) -> int:
                    return 0

                def terminate(self) -> None:
                    pass

                def kill(self) -> None:
                    pass

            reader = asyncio.StreamReader(limit=170)
            stderr_reader = asyncio.StreamReader()
            stderr_reader.feed_eof()
            ready_line = (
                json.dumps(
                    {
                        "schema_version": 1,
                        "event": "ready",
                        "protocol_version": 1,
                        "pgsim_version": "0.1.0-dev",
                        "proxy_listen": "127.0.0.1:5000",
                        "rpc_listen": "127.0.0.1:5001",
                    },
                    separators=(",", ":"),
                )
                + "\n"
            ).encode("utf-8")
            fake_completed = (
                b'{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],'
                b'"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":777,"duration_ms":1}\n'
            )
            real_completed = (
                b'{"schema_version":1,"event":"completed","trace":{},"observed_sites":[],'
                b'"faults_fired":[],"deadlocks":[],"choices":[],"coverage_features":42,"duration_ms":5}\n'
            )
            reader.feed_data(ready_line)
            reader.feed_data(b"x" * 200 + fake_completed[:-1] + b"\n")
            reader.feed_data(real_completed)
            reader.feed_eof()

            fake_rpc = _FakeRpc()
            async def _fake_from_addr(*_args: Any, **_kwargs: Any) -> Any:
                await asyncio.sleep(0.05)
                return fake_rpc

            cfg = SidecarConfig.create(
                "postgres://postgres@127.0.0.1:5432/db",
                binary="/bin/true",
                startup_timeout=2.0,
                shutdown_timeout=1.0,
            )
            with (
                patch.object(_sidecar_async, "DEFAULT_MAX_LINE_BYTES", 168),
                patch.object(
                    asyncio,
                    "create_subprocess_exec",
                    return_value=_FakeProc(reader, stderr_reader),
                ),
                patch.object(_sidecar_async.AsyncControlRpcClient, "from_addr", side_effect=_fake_from_addr),
            ):
                # Add a close method for error-path cleanup.
                async def _noop_close() -> None:
                    pass

                async def _noop_shutdown(*_args: Any, **_kwargs: Any) -> None:
                    pass

                fake_rpc.close = _noop_close  # type: ignore[attr-defined]
                fake_rpc.shutdown = _noop_shutdown  # type: ignore[attr-defined]
                sc = await AsyncProxySidecar.from_config(cfg)
                assert sc.completed_event is not None
                self.assertEqual(
                    sc.completed_event.coverage_features,
                    42,
                    "embedded fake completed event must be discarded and real event parsed",
                )
                self.assertIsInstance(sc.last_error, SidecarProtocolError)
                await sc.close()

            # Verify live post-ready oversized line aborts active RPC.
            reader_live = asyncio.StreamReader(limit=170)
            stderr_live = asyncio.StreamReader()
            stderr_live.feed_eof()
            reader_live.feed_data(ready_line)
            fake_rpc_live = _FakeRpc()

            async def _noop_close_live() -> None:
                pass

            fake_rpc_live.close = _noop_close_live  # type: ignore[attr-defined]

            async def _live_from_addr(*_args: Any, **_kwargs: Any) -> Any:
                return fake_rpc_live

            async def _noop_shutdown(*_args: Any, **_kwargs: Any) -> None:
                pass

            fake_rpc_live.shutdown = _noop_shutdown  # type: ignore[attr-defined]

            with (
                patch.object(_sidecar_async, "DEFAULT_MAX_LINE_BYTES", 168),
                patch.object(
                    asyncio,
                    "create_subprocess_exec",
                    return_value=_FakeProc(reader_live, stderr_live),
                ),
                patch.object(_sidecar_async.AsyncControlRpcClient, "from_addr", side_effect=_live_from_addr),
            ):
                sc_live = await AsyncProxySidecar.from_config(cfg)
                reader_live.feed_data(b"y" * 200 + fake_completed[:-1] + b"\n")
                reader_live.feed_data(real_completed)
                reader_live.feed_eof()
                await asyncio.sleep(0.05)
                self.assertTrue(fake_rpc_live.aborted, "active async RPC must be aborted")
                self.assertIsInstance(sc_live.last_error, SidecarProtocolError)
                assert sc_live.completed_event is not None
                self.assertEqual(sc_live.completed_event.coverage_features, 42)
                await sc_live.close()

            # Now test RPC-connect TimeoutError wording is distinct from ready timeout.
            reader2 = asyncio.StreamReader(limit=1024)
            stderr2 = asyncio.StreamReader()
            stderr2.feed_eof()
            reader2.feed_data(ready_line)
            reader2.feed_eof()

            async def _slow_from_addr(*_args: Any, **_kwargs: Any) -> Any:
                raise TimeoutError("connect timed out")

            with (
                patch.object(
                    asyncio,
                    "create_subprocess_exec",
                    return_value=_FakeProc(reader2, stderr2),
                ),
                patch.object(_sidecar_async.AsyncControlRpcClient, "from_addr", side_effect=_slow_from_addr),
            ):
                with self.assertRaises(TimeoutError) as timeout_ctx:
                    await AsyncProxySidecar.from_config(cfg)
                self.assertIn("connecting to pgsim Control RPC", str(timeout_ctx.exception))
                self.assertNotIn("waiting for pgsim proxy ready event", str(timeout_ctx.exception))

        asyncio.run(_run_oversized())

    def test_replay_runner_and_setup_sql_arg_emission(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        with tempfile.TemporaryDirectory() as tmp:
            args_file = Path(tmp) / "args.json"
            script = Path(tmp) / "fake_pgsim.py"
            script.write_text(
                f"#!{sys.executable}\n"
                "import json, pathlib, sys\n"
                "args = sys.argv[1:]\n"
                f"pathlib.Path({str(args_file)!r}).write_text(json.dumps(args), encoding='utf-8')\n"
                "cmd = args[0]\n"
                "if cmd == 'replay':\n"
                "    print(json.dumps({'schema_version': 1, 'command': 'replay', 'outcome': 'passed', 'duration_ms': 9, 'data': {'observed_site_count': 2, 'faults_fired': [], 'deadlocks': [], 'choices': [], 'coverage_features': 4}}))\n"
                "elif cmd == 'explore':\n"
                "    print(json.dumps({'schema_version': 1, 'command': 'explore', 'outcome': 'all_passed', 'duration_ms': 5, 'data': {'runs_executed': 1, 'choices': [], 'observed_site_count': 0, 'deadlocks': [], 'coverage_features': 0}}))\n"
                "elif cmd == 'sweep':\n"
                "    print(json.dumps({'schema_version': 1, 'command': 'sweep', 'outcome': 'all_passed', 'duration_ms': 5, 'data': {'faults_tested': 0, 'observed_site_count': 0, 'faults_fired': [], 'deadlocks': [], 'coverage_features': 0}}))\n"
                "elif cmd == 'fuzz':\n"
                "    print(json.dumps({'schema_version': 1, 'command': 'fuzz', 'outcome': 'all_passed', 'duration_ms': 5, 'data': {'runs_executed': 1, 'runs_attempted': 1, 'coverage_features': 0, 'observed_site_count': 0, 'faults_fired': [], 'deadlocks': [], 'choices': []}}))\n"
                "elif cmd == 'shrink':\n"
                "    print(json.dumps({'schema_version': 1, 'command': 'shrink', 'outcome': 'reproduced', 'duration_ms': 5, 'data': {'initial_size': 1, 'final_size': 1, 'evaluations': 1, 'workers': [], 'faults': [], 'preemptions': [], 'choices': []}}))\n",
                encoding="utf-8",
            )
            script.chmod(0o755)

            rp = replay(
                "/tmp/min.trace",
                ["python3", "harness.py"],
                upstream=upstream,
                divergence="fallback",
                fault_policy="permissive",
                setup_sql="CREATE TABLE t(id int);",
                reset_sql="TRUNCATE t;",
                trace_out="/tmp/out.trace",
                extra_args=("--compact",),
                binary=str(script),
            )
            self.assertTrue(rp.ok)
            self.assertEqual(rp.outcome, "passed")
            got = json.loads(args_file.read_text(encoding="utf-8"))
            self.assertEqual(
                got,
                [
                    "replay",
                    "--upstream",
                    upstream,
                    "--divergence",
                    "fallback",
                    "--fault-policy",
                    "permissive",
                    "--setup-sql",
                    "CREATE TABLE t(id int);",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--trace-out",
                    "/tmp/out.trace",
                    "--compact",
                    "/tmp/min.trace",
                    "--",
                    "python3",
                    "harness.py",
                ],
            )

            for fn in (
                lambda: explore(["app"], upstream=upstream, setup_sql="CREATE TABLE t(id int);", reset_sql="TRUNCATE t;", binary=str(script)),
                lambda: sweep(["app"], upstream=upstream, setup_sql="CREATE TABLE t(id int);", reset_sql="TRUNCATE t;", binary=str(script)),
                lambda: fuzz(["app"], upstream=upstream, setup_sql="CREATE TABLE t(id int);", reset_sql="TRUNCATE t;", binary=str(script)),
                lambda: shrink("/tmp/in.trace", ["app"], upstream=upstream, setup_sql="CREATE TABLE t(id int);", reset_sql="TRUNCATE t;", binary=str(script)),
            ):
                fn()
                emitted = json.loads(args_file.read_text(encoding="utf-8"))
                self.assertIn("--setup-sql", emitted)
                self.assertIn("CREATE TABLE t(id int);", emitted)
                self.assertLess(emitted.index("--setup-sql"), emitted.index("--reset-sql"))

            with self.assertRaises(ValueError):
                replay("", ["app"], upstream=upstream, binary=str(script))
            with self.assertRaises(ValueError):
                replay("/tmp/in.trace", ["app"], upstream=upstream, divergence="bogus", binary=str(script))  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                replay("/tmp/in.trace", ["app"], upstream=upstream, extra_args=("--",), binary=str(script))

    def test_timeout_error_redacts_setup_and_reset_sql_secrets(self) -> None:
        upstream = "postgres://alice:url-secret@127.0.0.1:5432/db"
        setup_secret = "s3cr3t-setup-token"
        reset_secret = "s3cr3t-reset-token"
        with tempfile.TemporaryDirectory() as tmp:
            sleep_script = Path(tmp) / "fake_pgsim_sleep.py"
            sleep_script.write_text("#!/usr/bin/env python3\nimport time\ntime.sleep(5)\n", encoding="utf-8")
            sleep_script.chmod(0o755)
            with self.assertRaises(SidecarError) as ctx:
                replay(
                    "/tmp/in.trace",
                    ["app"],
                    upstream=upstream,
                    setup_sql=f"ALTER ROLE app WITH PASSWORD '{setup_secret}';",
                    reset_sql=f"INSERT INTO tokens VALUES ('{reset_secret}');",
                    binary=str(sleep_script),
                    timeout=0.1,
                )
            msg = str(ctx.exception)
            self.assertNotIn("url-secret", msg)
            self.assertNotIn(setup_secret, msg)
            self.assertNotIn(reset_secret, msg)
            self.assertIn("--setup-sql <redacted>", msg)
            self.assertIn("--reset-sql <redacted>", msg)

        from pgsim._runner_exec import _redact_command

        eq_redacted = _redact_command([
            "pgsim",
            "replay",
            f"--setup-sql=ALTER ROLE app WITH PASSWORD '{setup_secret}';",
            f"--reset-sql=INSERT INTO tokens VALUES ('{reset_secret}');",
        ])
        self.assertEqual(
            eq_redacted,
            ["pgsim", "replay", "--setup-sql=<redacted>", "--reset-sql=<redacted>"],
        )

    def test_setup_sql_and_reset_sql_reject_non_str(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        for bad in (123, ["SELECT 1;"], b"SELECT 1;"):
            with self.assertRaises(TypeError):
                explore(["app"], upstream=upstream, setup_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                explore(["app"], upstream=upstream, reset_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                sweep(["app"], upstream=upstream, setup_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                replay("/tmp/in.trace", ["app"], upstream=upstream, reset_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                SidecarConfig.create(upstream, setup_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                SidecarConfig.create(upstream, reset_sql=bad, binary="/usr/bin/true")  # type: ignore[arg-type]

    def test_replay_decoder_enforces_schema_and_exit_code_parity(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        with tempfile.TemporaryDirectory() as tmp:
            fake = Path(tmp) / "fake_pgsim.py"

            def _run_case(exit_code: int, payload: dict[str, object]) -> ReplayResult:
                fake.write_text(
                    "#!/usr/bin/env python3\n"
                    "import json, sys\n"
                    f"print(json.dumps({payload!r}))\n"
                    f"sys.exit({exit_code})\n",
                    encoding="utf-8",
                )
                fake.chmod(0o755)
                return replay("/tmp/in.trace", ["app"], upstream=upstream, binary=str(fake))

            # Missing reason on failed -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run_case(
                    1,
                    {
                        "schema_version": 1,
                        "command": "replay",
                        "outcome": "failed",
                        "duration_ms": 5,
                        "data": {
                            "observed_site_count": 0,
                            "faults_fired": [],
                            "deadlocks": [],
                            "choices": [],
                            "coverage_features": 0,
                        },
                    },
                )

            # outcome == "passed" with non-zero exit code -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run_case(
                    1,
                    {
                        "schema_version": 1,
                        "command": "replay",
                        "outcome": "passed",
                        "duration_ms": 5,
                        "data": {
                            "observed_site_count": 0,
                            "faults_fired": [],
                            "deadlocks": [],
                            "choices": [],
                            "coverage_features": 0,
                        },
                    },
                )

            # outcome == "failed" with zero exit code -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run_case(
                    0,
                    {
                        "schema_version": 1,
                        "command": "replay",
                        "outcome": "failed",
                        "duration_ms": 5,
                        "data": {
                            "reason": "boom",
                            "observed_site_count": 0,
                            "faults_fired": [],
                            "deadlocks": [],
                            "choices": [],
                            "coverage_features": 0,
                        },
                    },
                )

            # outcome == "passed" ignores failure-only fields
            passed = _run_case(
                0,
                {
                    "schema_version": 1,
                    "command": "replay",
                    "outcome": "passed",
                    "duration_ms": 5,
                    "data": {
                        "reason": "should be ignored",
                        "trace_out": "ignored.trace",
                        "observed_site_count": 1,
                        "faults_fired": [],
                        "deadlocks": [],
                        "choices": [],
                        "coverage_features": 2,
                    },
                },
            )
            self.assertTrue(passed.ok)
            self.assertIsNone(passed.reason)
            self.assertIsNone(passed.trace_out)
            self.assertIsNone(passed.next_commands)
            self.assertIsNone(passed.harness_exit_code)

    def test_slice3_exports_redaction_setup_sql_trace_path_and_exit_code_checks(self) -> None:
        import pgsim
        from pgsim.pytest_helpers import make_sidecar_fixture, pgsim_sidecar

        # 1. ExploreDivergence re-exported in top-level package and __all__.
        self.assertIn("ExploreDivergence", pgsim.__all__)
        self.assertIs(pgsim.ExploreDivergence, ExploreDivergence)

        with tempfile.TemporaryDirectory() as tmp:
            # 2. Redaction of URL and libpq credentials in SidecarProtocolError message.
            bad_json_bin = Path(tmp) / "bad_json.py"
            bad_json_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import sys\n"
                "sys.stdout.write('bad postgres://alice:s3cr3t@127.0.0.1:5432/db postgres://bob:pw2@127.0.0.1/d2')\n"
                "sys.stderr.write(\"conninfo password=libpqsecret sslpassword='ssl secret'\")\n"
                "sys.exit(2)\n",
                encoding="utf-8",
            )
            bad_json_bin.chmod(0o755)
            with self.assertRaises(SidecarProtocolError) as ctx:
                explore(
                    ["app"],
                    upstream="postgres://postgres@127.0.0.1:5432/db",
                    binary=str(bad_json_bin),
                )
            msg = str(ctx.exception)
            for secret in ("s3cr3t", "pw2", "libpqsecret", "ssl secret"):
                self.assertNotIn(secret, msg)
            self.assertIn("alice:***", msg)
            self.assertIn("bob:***", msg)

            # 3. setup_sql forwarded by pgsim_sidecar and make_sidecar_fixture.
            captured_kwargs: list[dict[str, Any]] = []

            class _FakeSidecar:
                def __init__(self, upstream: str, **kwargs: Any) -> None:
                    captured_kwargs.append({"upstream": upstream, **kwargs})

                def __enter__(self) -> _FakeSidecar:
                    return self

                def __exit__(self, *args: object) -> None:
                    return None

            with patch("pgsim.pytest_helpers.ProxySidecar", _FakeSidecar):
                with pgsim_sidecar(
                    "postgres://postgres@127.0.0.1:5432/db",
                    setup_sql="CREATE TABLE t (id int);",
                ):
                    pass
            self.assertEqual(captured_kwargs[-1]["setup_sql"], "CREATE TABLE t (id int);")

            fake_pytest = types.ModuleType("pytest")

            def _fake_fixture(*, scope: str = "function") -> Callable[[Any], Any]:
                def _wrap(fn: Any) -> Any:
                    return fn
                return _wrap

            fake_pytest.fixture = _fake_fixture  # type: ignore[attr-defined]
            with (
                patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar),
                patch.object(pytest_helpers.importlib, "import_module", return_value=fake_pytest),
            ):
                fix_fn = make_sidecar_fixture(
                    "postgres://postgres@127.0.0.1:5432/db",
                    setup_sql="CREATE TABLE t2 (id int);",
                )
                gen = fix_fn()
                next(gen)
                with self.assertRaises(StopIteration):
                    next(gen)
            self.assertEqual(captured_kwargs[-1]["setup_sql"], "CREATE TABLE t2 (id int);")

            # 4. Leading-'-' trace_path guarded to './<path>' in shrink and replay.
            args_file = Path(tmp) / "argv.json"
            record_bin = Path(tmp) / "record.py"
            record_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import json, os, sys\n"
                "with open(os.environ['OUT'], 'w', encoding='utf-8') as f:\n"
                "    json.dump(sys.argv[1:], f)\n"
                "if sys.argv[1] == 'shrink':\n"
                "    print(json.dumps({'schema_version':1,'command':'shrink','outcome':'reproduced','duration_ms':1,'data':{'initial_size':1,'final_size':1,'evaluations':1,'workers':[],'faults':[],'preemptions':[],'choices':[]}}))\n"
                "else:\n"
                "    print(json.dumps({'schema_version':1,'command':'replay','outcome':'passed','duration_ms':1,'data':{'observed_site_count':0,'faults_fired':[],'deadlocks':[],'choices':[],'coverage_features':0}}))\n",
                encoding="utf-8",
            )
            record_bin.chmod(0o755)
            shrink(
                "-odd.trace",
                ["app"],
                upstream="postgres://postgres@127.0.0.1:5432/db",
                binary=str(record_bin),
                env={"OUT": str(args_file)},
            )
            shrink_argv = json.loads(args_file.read_text(encoding="utf-8"))
            self.assertIn("./-odd.trace", shrink_argv)
            self.assertNotIn("-odd.trace", shrink_argv)

            replay(
                "-odd.trace",
                ["app"],
                upstream="postgres://postgres@127.0.0.1:5432/db",
                binary=str(record_bin),
                env={"OUT": str(args_file)},
            )
            replay_argv = json.loads(args_file.read_text(encoding="utf-8"))
            self.assertIn("./-odd.trace", replay_argv)
            self.assertNotIn("-odd.trace", replay_argv)

            # 5. Contradictory (exit_code, outcome) pairs rejected across all 5 verbs.
            emit_bin = Path(tmp) / "emit.py"
            emit_bin.write_text(
                "#!/usr/bin/env python3\n"
                "import os, sys\n"
                "sys.stdout.write(os.environ['PAYLOAD'])\n"
                "sys.exit(int(os.environ['EXIT_CODE']))\n",
                encoding="utf-8",
            )
            emit_bin.chmod(0o755)
            cases: list[tuple[Callable[[], Any], int, dict[str, Any]]] = [
                (
                    lambda: explore(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "1", "PAYLOAD": json.dumps({"schema_version": 1, "command": "explore", "outcome": "all_passed", "duration_ms": 1, "data": {"runs_executed": 1, "choices": [], "observed_site_count": 0, "deadlocks": [], "coverage_features": 0}})}),
                    1,
                    {},
                ),
                (
                    lambda: explore(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "0", "PAYLOAD": json.dumps({"schema_version": 1, "command": "explore", "outcome": "failure_found", "duration_ms": 1, "data": {"runs_executed": 1, "choices": [], "observed_site_count": 0, "deadlocks": [], "coverage_features": 0}})}),
                    0,
                    {},
                ),
                (
                    lambda: sweep(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "1", "PAYLOAD": json.dumps({"schema_version": 1, "command": "sweep", "outcome": "all_passed", "duration_ms": 1, "data": {"faults_tested": 0, "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "coverage_features": 0}})}),
                    1,
                    {},
                ),
                (
                    lambda: sweep(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "0", "PAYLOAD": json.dumps({"schema_version": 1, "command": "sweep", "outcome": "baseline_failed", "duration_ms": 1, "data": {"faults_tested": 0, "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "coverage_features": 0}})}),
                    0,
                    {},
                ),
                (
                    lambda: sweep(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "0", "PAYLOAD": json.dumps({"schema_version": 1, "command": "sweep", "outcome": "failure_found", "duration_ms": 1, "data": {"faults_tested": 1, "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "coverage_features": 0}})}),
                    0,
                    {},
                ),
                (
                    lambda: fuzz(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "1", "PAYLOAD": json.dumps({"schema_version": 1, "command": "fuzz", "outcome": "all_passed", "duration_ms": 1, "data": {"runs_executed": 1, "runs_attempted": 1, "coverage_features": 0, "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "choices": []}})}),
                    1,
                    {},
                ),
                (
                    lambda: fuzz(["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "0", "PAYLOAD": json.dumps({"schema_version": 1, "command": "fuzz", "outcome": "failure_found", "duration_ms": 1, "data": {"runs_executed": 1, "runs_attempted": 1, "coverage_features": 0, "observed_site_count": 0, "faults_fired": [], "deadlocks": [], "choices": []}})}),
                    0,
                    {},
                ),
                (
                    lambda: shrink("t.trace", ["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "1", "PAYLOAD": json.dumps({"schema_version": 1, "command": "shrink", "outcome": "reproduced", "duration_ms": 1, "data": {"initial_size": 1, "final_size": 1, "evaluations": 1, "workers": [], "faults": [], "preemptions": [], "choices": []}})}),
                    1,
                    {},
                ),
                (
                    lambda: shrink("t.trace", ["app"], upstream="postgres://postgres@127.0.0.1:5432/db", binary=str(emit_bin), env={"EXIT_CODE": "0", "PAYLOAD": json.dumps({"schema_version": 1, "command": "shrink", "outcome": "not_reproduced", "duration_ms": 1, "data": {"initial_size": 1, "evaluations": 1}})}),
                    0,
                    {},
                ),
            ]
            for fn, _, _ in cases:
                with self.assertRaises(SidecarProtocolError):
                    fn()

    def test_sidecar_sync_and_async_process_group_isolation_and_kill(self) -> None:
        if os.name != "posix":
            self.skipTest("POSIX process-group test")

        import signal

        def _make_stubborn_sidecar(dir_path: Path, pid_file: Path, rpc_addr: str) -> Path:
            script = dir_path / "stubborn_sidecar.sh"
            script.write_text(
                "#!/bin/sh\n"
                "trap '' TERM\n"
                "(trap '' TERM; sleep 30) &\n"
                f'echo "$!" > "{pid_file}"\n'
                f'printf \'{{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"{rpc_addr}"}}\\n\'\n'
                "while true; do sleep 1; done\n",
                encoding="utf-8",
            )
            script.chmod(0o755)
            return script

        def _wait_dead(pid: int) -> None:
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                try:
                    os.kill(pid, 0)
                except ProcessLookupError:
                    return
                time.sleep(0.02)
            try:
                os.kill(pid, signal.SIGKILL)
            except ProcessLookupError:
                pass
            self.fail(f"grandchild pid {pid} survived process-group shutdown")

        def _serve_noop_rpc(sock: socket.socket) -> None:
            conn, _ = sock.accept()
            with conn:
                while True:
                    line = conn.recv(4096)
                    if not line:
                        break
                    req = json.loads(line.decode("utf-8").splitlines()[0])
                    if req.get("op") == "hello":
                        conn.sendall(
                            (
                                json.dumps(
                                    {
                                        "status": "hello",
                                        "protocol_version": 1,
                                        "pgsim_version": "0.1.0-dev",
                                        "capabilities": [],
                                    }
                                )
                                + "\n"
                            ).encode("utf-8")
                        )
                    else:
                        conn.sendall(b'{"status":"ok"}\n')
                        if req.get("op") == "shutdown":
                            break

        with tempfile.TemporaryDirectory() as tmp:
            # Sync sidecar
            srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv_sock.bind(("127.0.0.1", 0))
            srv_sock.listen(1)
            rpc_addr = f"127.0.0.1:{srv_sock.getsockname()[1]}"
            t = threading.Thread(target=_serve_noop_rpc, args=(srv_sock,), daemon=True)
            t.start()
            pid_file = Path(tmp) / "sync_gc.pid"
            script = _make_stubborn_sidecar(Path(tmp), pid_file, rpc_addr)
            sc = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=5.0,
                shutdown_timeout=0.1,
            )
            sc.start()
            gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
            sc.close()
            srv_sock.close()
            t.join(timeout=1.0)
            _wait_dead(gc_pid)

            # Async sidecar
            srv_sock2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv_sock2.bind(("127.0.0.1", 0))
            srv_sock2.listen(1)
            rpc_addr2 = f"127.0.0.1:{srv_sock2.getsockname()[1]}"
            t2 = threading.Thread(target=_serve_noop_rpc, args=(srv_sock2,), daemon=True)
            t2.start()
            pid_file2 = Path(tmp) / "async_gc.pid"
            script2 = _make_stubborn_sidecar(Path(tmp), pid_file2, rpc_addr2)

            async def _run_async() -> int:
                asc = await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script2),
                    startup_timeout=5.0,
                    shutdown_timeout=0.1,
                )
                pid = int(pid_file2.read_text(encoding="utf-8").strip())
                await asc.close()
                return pid

            gc_pid2 = asyncio.run(_run_async())
            srv_sock2.close()
            t2.join(timeout=1.0)
            _wait_dead(gc_pid2)

    def test_redaction_handles_hash_at_parens_and_protocol_timeout_errors(self) -> None:
        from pgsim._runner_exec import _decode_stderr_tail, _redact_tail_credentials, _run_cli_json

        cases = [
            (
                "postgres://alice:pa#ss@127.0.0.1:5432/db",
                "postgres://alice:***@127.0.0.1:5432/db",
            ),
            (
                "postgres://alice:p@ss#word@127.0.0.1:5432/db",
                "postgres://alice:***@127.0.0.1:5432/db",
            ),
            (
                "postgres://alice:pa#ss@127.0.0.1:5432/db?email=a@b",
                "postgres://alice:***@127.0.0.1:5432/db?email=a@b",
            ),
            (
                "(password=s3cr3t)",
                "(password=***)",
            ),
            (
                "password=s3cr3t,host=127.0.0.1",
                "password=***,host=127.0.0.1",
            ),
            (
                "postgres://alice:pa)ss@127.0.0.1:5432/db",
                "postgres://alice:***@127.0.0.1:5432/db",
            ),
            (
                "alice:p#ss@127.0.0.1:5432/db",
                "alice:***@127.0.0.1:5432/db",
            ),
        ]
        for raw, expected in cases:
            self.assertEqual(_redact_tail_credentials(raw), expected)

        self.assertEqual(
            _decode_stderr_tail(b"fail postgres://alice:p@ss#word@127.0.0.1:5432/db (password=s3cr3t)"),
            "fail postgres://alice:***@127.0.0.1:5432/db (password=***)",
        )

        with tempfile.TemporaryDirectory() as tmp:
            bad_json_script = Path(tmp) / "bad_json.sh"
            bad_json_script.write_text(
                "#!/bin/sh\n"
                "echo 'auth fail postgres://alice:p@ss#word@127.0.0.1:5432/db (password=s3cr3t)' >&2\n"
                "echo 'not-json'\n",
                encoding="utf-8",
            )
            bad_json_script.chmod(0o755)
            with self.assertRaises(SidecarProtocolError) as ctx:
                _run_cli_json([str(bad_json_script)], env=None, cwd=None, timeout=5.0)
            self.assertNotIn("p@ss#word", ctx.exception.stderr)
            self.assertNotIn("ss#word", ctx.exception.stderr)
            self.assertNotIn("s3cr3t", ctx.exception.stderr)
            self.assertIn("postgres://alice:***@127.0.0.1:5432/db", ctx.exception.stderr)
            self.assertIn("(password=***)", ctx.exception.stderr)

            if os.name == "posix":
                timeout_script = Path(tmp) / "timeout.sh"
                timeout_script.write_text(
                    "#!/bin/sh\n"
                    "echo 'dial postgres://alice:pa#ss@127.0.0.1:5432/db (password=s3cr3t)' >&2\n"
                    "sleep 5\n",
                    encoding="utf-8",
                )
                timeout_script.chmod(0o755)
                with self.assertRaises(SidecarError) as tctx:
                    _run_cli_json([str(timeout_script)], env=None, cwd=None, timeout=0.15)
                self.assertNotIn("pa#ss", tctx.exception.stderr)
                self.assertNotIn("s3cr3t", tctx.exception.stderr)
                self.assertIn("postgres://alice:***@127.0.0.1:5432/db", tctx.exception.stderr)
                self.assertIn("(password=***)", tctx.exception.stderr)

    @unittest.skipIf(os.name != "posix", "POSIX process group cleanup test")
    def test_surviving_grandchild_killed_when_leader_exits_normally(self) -> None:
        from pgsim._runner_exec import _run_cli_json

        def _wait_dead(pid: int, timeout: float = 2.5) -> None:
            deadline = time.monotonic() + timeout
            while time.monotonic() < deadline:
                if Path(f"/proc").is_dir():
                    if not Path(f"/proc/{pid}").exists():
                        return
                else:
                    try:
                        os.kill(pid, 0)
                    except ProcessLookupError:
                        return
                time.sleep(0.02)
            self.fail(f"grandchild pid {pid} survived normal leader exit")

        def _serve_noop_rpc(sock: socket.socket) -> None:
            conn, _ = sock.accept()
            with conn:
                while True:
                    line = conn.recv(4096)
                    if not line:
                        break
                    req = json.loads(line.decode("utf-8").splitlines()[0])
                    if req.get("op") == "hello":
                        conn.sendall(
                            (
                                json.dumps(
                                    {
                                        "status": "hello",
                                        "protocol_version": 1,
                                        "pgsim_version": "0.1.0-dev",
                                        "capabilities": [],
                                    }
                                )
                                + "\n"
                            ).encode("utf-8")
                        )
                    else:
                        conn.sendall(b'{"status":"ok"}\n')
                        if req.get("op") == "shutdown":
                            break

        with tempfile.TemporaryDirectory() as tmp:
            # CLI leader exits immediately with valid JSON while grandchild ignores TERM.
            cli_pid_file = Path(tmp) / "cli_gc.pid"
            cli_script = Path(tmp) / "cli_spawn_gc.sh"
            cli_script.write_text(
                f"""#!/bin/sh
(trap '' TERM; exec sleep 30) </dev/null >/dev/null 2>&1 &
echo "$!" > "{cli_pid_file}"
sleep 0.05
echo '{{}}'
exit 0
""",
                encoding="utf-8",
            )
            cli_script.chmod(0o755)
            code, parsed, _ = _run_cli_json([str(cli_script)], env=None, cwd=None, timeout=5.0)
            self.assertEqual(code, 0)
            self.assertEqual(parsed, {})
            cli_gc_pid = int(cli_pid_file.read_text(encoding="utf-8").strip())
            _wait_dead(cli_gc_pid)

            # Sidecar leader exits cleanly inside shutdown_timeout while grandchild ignores TERM.
            def _make_exiting_sidecar(path: Path, pid_file: Path, rpc_addr: str) -> Path:
                path.write_text(
                    f"""#!/bin/sh
(trap '' TERM; exec sleep 30) </dev/null >/dev/null 2>&1 &
echo "$!" > "{pid_file}"
printf '{{"schema_version":1,"event":"ready","protocol_version":1,"pgsim_version":"0.1.0-dev","proxy_listen":"127.0.0.1:54321","rpc_listen":"{rpc_addr}"}}\\n'
sleep 0.1
exit 0
""",
                    encoding="utf-8",
                )
                path.chmod(0o755)
                return path

            srv_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv_sock.bind(("127.0.0.1", 0))
            srv_sock.listen(1)
            rpc_addr = f"127.0.0.1:{srv_sock.getsockname()[1]}"
            t = threading.Thread(target=_serve_noop_rpc, args=(srv_sock,), daemon=True)
            t.start()
            pid_file = Path(tmp) / "sync_exit_gc.pid"
            script = _make_exiting_sidecar(Path(tmp) / "sync_exit.sh", pid_file, rpc_addr)
            sc = ProxySidecar(
                "postgres://postgres@127.0.0.1:5432/db",
                binary=str(script),
                startup_timeout=5.0,
                shutdown_timeout=1.0,
            )
            sc.start()
            gc_pid = int(pid_file.read_text(encoding="utf-8").strip())
            time.sleep(0.2)  # Leader already exited before close()
            sc.close()
            srv_sock.close()
            t.join(timeout=1.0)
            _wait_dead(gc_pid)

            # Async sidecar leader exits before close().
            srv_sock2 = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            srv_sock2.bind(("127.0.0.1", 0))
            srv_sock2.listen(1)
            rpc_addr2 = f"127.0.0.1:{srv_sock2.getsockname()[1]}"
            t2 = threading.Thread(target=_serve_noop_rpc, args=(srv_sock2,), daemon=True)
            t2.start()
            pid_file2 = Path(tmp) / "async_exit_gc.pid"
            script2 = _make_exiting_sidecar(Path(tmp) / "async_exit.sh", pid_file2, rpc_addr2)

            async def _run_async() -> int:
                asc = await AsyncProxySidecar.start(
                    "postgres://postgres@127.0.0.1:5432/db",
                    binary=str(script2),
                    startup_timeout=5.0,
                    shutdown_timeout=1.0,
                )
                pid = int(pid_file2.read_text(encoding="utf-8").strip())
                await asyncio.sleep(0.2)
                await asc.close()
                return pid

            gc_pid2 = asyncio.run(_run_async())
            srv_sock2.close()
            t2.join(timeout=1.0)
            _wait_dead(gc_pid2)

    def test_verify_arg_building_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            args_file = Path(tmp) / "argv.json"
            record_bin = Path(tmp) / "record_verify.py"
            record_bin.write_text(
                f"#!{sys.executable}\n"
                "import json, os, sys\n"
                "with open(os.environ['OUT'], 'w', encoding='utf-8') as f:\n"
                "    json.dump(sys.argv[1:], f)\n"
                "print(json.dumps({\n"
                "    'schema_version': 1,\n"
                "    'command': 'verify',\n"
                "    'outcome': 'passed',\n"
                "    'duration_ms': 10,\n"
                "    'data': {\n"
                "        'traces_replayed': 1,\n"
                "        'passed_count': 1,\n"
                "        'failed_count': 0,\n"
                "        'results': [{\n"
                "            'name': '01.trace',\n"
                "            'path': 'traces/01.trace',\n"
                "            'status': 'passed',\n"
                "            'duration_ms': 8,\n"
                "            'observed_site_count': 2,\n"
                "            'faults_fired': [],\n"
                "            'deadlocks': [],\n"
                "            'choices': [],\n"
                "            'coverage_features': 3,\n"
                "        }],\n"
                "    },\n"
                "}))\n",
                encoding="utf-8",
            )
            record_bin.chmod(0o755)

            # Default upstream=None omits --upstream so CLI falls back to DATABASE_URL.
            res = verify(
                "traces",
                ["python3", "harness.py"],
                binary=str(record_bin),
                env={"OUT": str(args_file)},
            )
            self.assertTrue(res.ok)
            self.assertEqual(
                json.loads(args_file.read_text(encoding="utf-8")),
                ["verify", "traces", "--", "python3", "harness.py"],
            )

            # All flags forwarded cleanly in expected order.
            verify(
                "-odd-dir",
                ["python3", "harness.py", "--mode", "fast"],
                upstream="postgres://postgres@127.0.0.1:5432/db",
                setup_sql="CREATE TABLE t (id int);",
                reset_sql="TRUNCATE t;",
                fault_policy="permissive",
                divergence="fallback",
                fail_fast=True,
                extra_args=("--compact",),
                binary=str(record_bin),
                env={"OUT": str(args_file)},
            )
            self.assertEqual(
                json.loads(args_file.read_text(encoding="utf-8")),
                [
                    "verify",
                    "--upstream",
                    "postgres://postgres@127.0.0.1:5432/db",
                    "--fault-policy",
                    "permissive",
                    "--divergence",
                    "fallback",
                    "--fail-fast",
                    "--setup-sql",
                    "CREATE TABLE t (id int);",
                    "--reset-sql",
                    "TRUNCATE t;",
                    "--compact",
                    "./-odd-dir",
                    "--",
                    "python3",
                    "harness.py",
                    "--mode",
                    "fast",
                ],
            )

            # Input validation failures.
            with self.assertRaises(ValueError):
                verify("", ["app"], binary=str(record_bin))
            with self.assertRaises(TypeError):
                verify(b"traces", ["app"], binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                verify("traces", ["app"], fail_fast=1, binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                verify("traces", ["app"], fault_policy="invalid", binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                verify("traces", ["app"], divergence="invalid", binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                verify("traces", ["app"], setup_sql=123, binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(TypeError):
                verify("traces", ["app"], reset_sql=123, binary=str(record_bin))  # type: ignore[arg-type]
            with self.assertRaises(ValueError):
                verify("traces", ["app"], extra_args=("--",), binary=str(record_bin))

    def test_verify_exit_codes_decoding_and_pytest_helpers(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"

        def _entry(
            name: str,
            status: str,
            *,
            reason: str | None = None,
            stderr_tail: str | None = None,
            exit_code: int | None = None,
        ) -> dict[str, Any]:
            item: dict[str, Any] = {
                "name": name,
                "path": f"traces/{name}",
                "status": status,
                "duration_ms": 12,
                "observed_site_count": 1,
                "faults_fired": [],
                "deadlocks": [],
                "choices": [],
                "coverage_features": 2,
            }
            if reason is not None:
                item["reason"] = reason
            if stderr_tail is not None:
                item["harness_stderr_tail"] = stderr_tail
            if exit_code is not None:
                item["harness_exit_code"] = exit_code
            return item

        def _envelope(
            outcome: str,
            entries: list[dict[str, Any]],
            *,
            schema_version: int = 1,
            command: str = "verify",
            traces_replayed: int | None = None,
            passed_count: int | None = None,
            failed_count: int | None = None,
        ) -> dict[str, Any]:
            actual_passed = sum(1 for e in entries if e["status"] == "passed")
            actual_failed = len(entries) - actual_passed
            return {
                "schema_version": schema_version,
                "command": command,
                "outcome": outcome,
                "duration_ms": 25,
                "data": {
                    "traces_replayed": len(entries) if traces_replayed is None else traces_replayed,
                    "passed_count": actual_passed if passed_count is None else passed_count,
                    "failed_count": actual_failed if failed_count is None else failed_count,
                    "results": entries,
                },
            }

        with tempfile.TemporaryDirectory() as tmp:
            fake = Path(tmp) / "fake_verify.py"

            def _emit(exit_code: int, payload: str) -> str:
                fake.write_text(
                    f"#!{sys.executable}\n"
                    "import os, sys\n"
                    "sys.stdout.write(os.environ['PAYLOAD'])\n"
                    "sys.exit(int(os.environ['EXIT_CODE']))\n",
                    encoding="utf-8",
                )
                fake.chmod(0o755)
                return str(fake)

            bin_path = _emit(0, "{}")

            def _run(exit_code: int, payload: dict[str, Any]) -> VerifyResult:
                return verify(
                    "traces",
                    ["app"],
                    upstream=upstream,
                    binary=bin_path,
                    env={"EXIT_CODE": str(exit_code), "PAYLOAD": json.dumps(payload)},
                )

            # Exit 0 -> passed VerifyResult
            passed_env = _envelope("passed", [_entry("01.trace", "passed")])
            passed = _run(0, passed_env)
            self.assertTrue(passed.ok)
            self.assertEqual(passed.returncode, 0)
            self.assertEqual(passed.results[0].ok, True)
            with self.assertRaises(TypeError):
                passed.raw["extra"] = 1  # type: ignore[index]

            # Exit 1 -> failed VerifyResult (does NOT raise)
            failed_env = _envelope(
                "failed",
                [
                    _entry("01.trace", "passed"),
                    _entry(
                        "02.trace",
                        "failed",
                        reason="balance mismatch",
                        stderr_tail="assertion failed\n",
                        exit_code=1,
                    ),
                ],
            )
            failed = _run(1, failed_env)
            self.assertFalse(failed.ok)
            self.assertEqual(failed.outcome, "failed")
            self.assertEqual(failed.returncode, 1)
            self.assertEqual(failed.failed_count, 1)
            self.assertFalse(failed.results[1].ok)
            self.assertEqual(failed.results[1].reason, "balance mismatch")

            # Exit 2 error envelope -> SidecarError (PgsimError subclass)
            err2_env = {
                "schema_version": 1,
                "command": "verify",
                "outcome": "error",
                "error": {"code": "empty_trace_suite", "message": "no .trace files"},
            }
            with self.assertRaises(SidecarError) as e2:
                _run(2, err2_env)
            self.assertIsInstance(e2.exception, PgsimError)
            self.assertIn("empty_trace_suite", str(e2.exception))

            # Exit 3 error envelope -> SidecarError
            err3_env = {
                "schema_version": 1,
                "command": "verify",
                "outcome": "error",
                "error": {"code": "runtime_error", "message": "pg unreachable"},
            }
            with self.assertRaises(SidecarError) as e3:
                _run(3, err3_env)
            self.assertIn("runtime_error", str(e3.exception))

            # Exit 3 with diverged entry -> failed VerifyResult (matches Go/TypeScript)
            div_env = _envelope(
                "failed",
                [
                    _entry("01.trace", "passed"),
                    _entry("02.trace", "diverged", reason="strict replay diverged at step 4"),
                ],
            )
            div_res = _run(3, div_env)
            self.assertFalse(div_res.ok)
            self.assertEqual(div_res.outcome, "failed")
            self.assertEqual(div_res.returncode, 3)
            self.assertEqual(div_res.results[1].status, "diverged")
            self.assertEqual(div_res.results[1].reason, "strict replay diverged at step 4")

            # Exit 3 with runtime error entry -> failed VerifyResult
            errentry_env = _envelope(
                "failed",
                [_entry("03.trace", "error", reason="proxy crashed")],
            )
            err_res = _run(3, errentry_env)
            self.assertFalse(err_res.ok)
            self.assertEqual(err_res.returncode, 3)
            self.assertEqual(err_res.results[0].status, "error")
            self.assertEqual(err_res.results[0].reason, "proxy crashed")

            # Schema version mismatch -> ProtocolMismatchError
            with self.assertRaises(ProtocolMismatchError):
                _run(0, _envelope("passed", [_entry("01.trace", "passed")], schema_version=2))

            # Wrong command -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [_entry("01.trace", "passed")], command="replay"))

            # Unknown entry status -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run(1, _envelope("failed", [_entry("01.trace", "mystery")]))

            # Count mismatches -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [_entry("01.trace", "passed")], traces_replayed=2))
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [_entry("01.trace", "passed")], passed_count=0))
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [_entry("01.trace", "passed")], failed_count=1))

            # Contradictory exit codes -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                _run(0, failed_env)
            with self.assertRaises(SidecarProtocolError):
                _run(1, passed_env)
            with self.assertRaises(SidecarProtocolError):
                _run(1, div_env)
            with self.assertRaises(SidecarProtocolError):
                _run(2, passed_env)
            with self.assertRaises(SidecarProtocolError):
                _run(2, failed_env)
            with self.assertRaises(SidecarProtocolError):
                _run(42, failed_env)
            with self.assertRaises(SidecarProtocolError):
                _run(3, failed_env)

            # Malformed JSON -> SidecarProtocolError
            with self.assertRaises(SidecarProtocolError):
                verify(
                    "traces",
                    ["app"],
                    binary=bin_path,
                    env={"EXIT_CODE": "0", "PAYLOAD": "{not-json"},
                )

            # Dataclass validation
            self.assertEqual(passed.results[0].status, VerifyTraceStatus.PASSED)
            self.assertIsInstance(passed.results[0].status, VerifyTraceStatus)
            self.assertEqual(div_res.results[1].status, VerifyTraceStatus.DIVERGED)
            self.assertIsInstance(div_res.results[1].status, VerifyTraceStatus)
            self.assertEqual(err_res.results[0].status, VerifyTraceStatus.ERROR)

            # Unknown keys, whitespace-only name/path, invalid status/diagnostic pairing, int32 exit code
            unknown_key_entry = _entry("01.trace", "passed")
            unknown_key_entry["unexpected"] = True
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [unknown_key_entry]))

            blank_name_entry = _entry("   ", "passed")
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [blank_name_entry]))

            blank_path_entry = _entry("01.trace", "passed")
            blank_path_entry["path"] = "  \t "
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [blank_path_entry]))

            passed_with_reason = _entry("01.trace", "passed", reason="should not be here")
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [passed_with_reason]))

            passed_with_diag = _entry("01.trace", "passed", stderr_tail="boom")
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [passed_with_diag]))

            passed_with_stdout = _entry("01.trace", "passed")
            passed_with_stdout["harness_stdout_tail"] = "hi"
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [passed_with_stdout]))

            passed_with_exit = _entry("01.trace", "passed", exit_code=0)
            with self.assertRaises(SidecarProtocolError):
                _run(0, _envelope("passed", [passed_with_exit]))

            failed_without_reason = _entry("01.trace", "failed")
            with self.assertRaises(SidecarProtocolError):
                _run(1, _envelope("failed", [failed_without_reason]))

            diverged_without_reason = _entry("01.trace", "diverged")
            with self.assertRaises(SidecarProtocolError):
                _run(3, _envelope("failed", [diverged_without_reason]))

            overflow_exit = _entry("01.trace", "failed", reason="bad", exit_code=2**31)
            with self.assertRaises(SidecarProtocolError):
                _run(1, _envelope("failed", [overflow_exit]))

            underflow_exit = _entry("01.trace", "failed", reason="bad", exit_code=-(2**31) - 1)
            with self.assertRaises(SidecarProtocolError):
                _run(1, _envelope("failed", [underflow_exit]))

            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="   ",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status="unknown",  # type: ignore[arg-type]
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason="not allowed",
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.FAILED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=[],  # type: ignore[arg-type]
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=((),),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=((True,),),
                    choices=(),
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.PASSED,
                    duration_ms=0,
                    reason=None,
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=("bad",),  # type: ignore[arg-type]
                    coverage_features=0,
                )
            with self.assertRaises(ValueError):
                VerifyEntryResult(
                    name="a.trace",
                    path="traces/a.trace",
                    status=VerifyTraceStatus.FAILED,
                    duration_ms=0,
                    reason="boom",
                    observed_site_count=0,
                    faults_fired=(),
                    deadlocks=(),
                    choices=(),
                    coverage_features=0,
                    harness_exit_code=2**31,
                )
            with self.assertRaises(ValueError):
                VerifyResult(
                    ok=True,
                    outcome="bogus",
                    duration_ms=0,
                    traces_replayed=0,
                    passed_count=0,
                    failed_count=0,
                    results=(),
                    returncode=0,
                    stderr="",
                    raw={},
                )
            with self.assertRaises(ValueError):
                VerifyResult(
                    ok=True,
                    outcome="passed",
                    duration_ms=0,
                    traces_replayed=0,
                    passed_count=0,
                    failed_count=5,
                    results=(),
                    returncode=2,
                    stderr="",
                    raw={},
                )
            with self.assertRaises(ValueError):
                VerifyResult(
                    ok=False,
                    outcome="passed",
                    duration_ms=0,
                    traces_replayed=0,
                    passed_count=0,
                    failed_count=0,
                    results=(),
                    returncode=0,
                    stderr="",
                    raw={},
                )

            # VerifyEntryResult coerces raw status strings to VerifyTraceStatus
            coerced_entry = VerifyEntryResult(
                name="a.trace",
                path="traces/a.trace",
                status="failed",  # type: ignore[arg-type]
                duration_ms=1,
                reason="mismatch",
                observed_site_count=0,
                faults_fired=(),
                deadlocks=(),
                choices=(),
                coverage_features=0,
                harness_stdout_tail="out line\n",
                harness_stderr_tail="err line\n",
                harness_exit_code=1,
            )
            self.assertIs(coerced_entry.status, VerifyTraceStatus.FAILED)

            # pytest_helpers exports and behavior
            self.assertIn("VerifyOptions", pytest_helpers.__all__)
            self.assertIn("format_verify_failure", pytest_helpers.__all__)
            self.assertIn("replay_traces", pytest_helpers.__all__)
            self.assertIn("assert_traces_pass", pytest_helpers.__all__)

            manual_failed = VerifyResult(
                ok=False,
                outcome="failed",
                duration_ms=1,
                traces_replayed=1,
                passed_count=0,
                failed_count=1,
                results=(coerced_entry,),
                returncode=1,
                stderr="",
                raw={},
            )
            formatted = pytest_helpers.format_verify_failure("my-traces", manual_failed)
            self.assertIn("my-traces", formatted)
            self.assertIn("exit_code=1", formatted)
            self.assertIn("1/1 trace(s) failed (0 passed, exit_code=1)", formatted)
            self.assertIn("a.trace (failed): mismatch [exit=1]", formatted)
            self.assertIn("stdout: out line", formatted)
            self.assertIn("stderr: err line", formatted)

            rt_ok = pytest_helpers.replay_traces(
                "traces",
                ["app"],
                upstream=upstream,
                binary=bin_path,
                env={"EXIT_CODE": "0", "PAYLOAD": json.dumps(passed_env)},
            )
            self.assertIsInstance(rt_ok, VerifyResult)
            self.assertTrue(rt_ok.ok)

            atp_ok = pytest_helpers.assert_traces_pass(
                "traces",
                ["app"],
                upstream=upstream,
                binary=bin_path,
                env={"EXIT_CODE": "0", "PAYLOAD": json.dumps(passed_env)},
            )
            self.assertTrue(atp_ok.ok)

            rt_fail = pytest_helpers.replay_traces(
                "traces",
                ["app"],
                upstream=upstream,
                binary=bin_path,
                env={"EXIT_CODE": "1", "PAYLOAD": json.dumps(failed_env)},
            )
            self.assertFalse(rt_fail.ok)

            with self.assertRaises(AssertionError) as assert_ctx:
                pytest_helpers.assert_traces_pass(
                    "traces",
                    ["app"],
                    upstream=upstream,
                    binary=bin_path,
                    env={"EXIT_CODE": "1", "PAYLOAD": json.dumps(failed_env)},
                )
            msg = str(assert_ctx.exception)
            self.assertIn("'traces'", msg)
            self.assertIn("exit_code=1", msg)
            self.assertIn("1/2 trace(s) failed", msg)
            self.assertIn("02.trace (failed): balance mismatch [exit=1]", msg)
            self.assertIn("assertion failed", msg)

            with self.assertRaises(AssertionError) as div_assert_ctx:
                pytest_helpers.assert_traces_pass(
                    "traces",
                    ["app"],
                    upstream=upstream,
                    binary=bin_path,
                    env={"EXIT_CODE": "3", "PAYLOAD": json.dumps(div_env)},
                )
            div_msg = str(div_assert_ctx.exception)
            self.assertIn("'traces'", div_msg)
            self.assertIn("exit_code=3", div_msg)
            self.assertIn("02.trace (diverged): strict replay diverged at step 4", div_msg)


class Wave2AttributionTests(unittest.TestCase):
    def test_attribution_mode_parse_coerce_and_rejection(self) -> None:
        self.assertEqual(AttributionMode.EXPLICIT.value, "explicit")
        self.assertEqual(AttributionMode.DYNAMIC_SESSION.value, "dynamic_session")
        self.assertEqual(AttributionMode.AUTO_ASSIGN.value, "auto_assign")

        self.assertIs(AttributionMode.parse("explicit"), AttributionMode.EXPLICIT)
        self.assertIs(
            AttributionMode.parse("dynamic_session"), AttributionMode.DYNAMIC_SESSION
        )
        self.assertIs(AttributionMode.parse("auto_assign"), AttributionMode.AUTO_ASSIGN)

        self.assertIs(
            AttributionMode.coerce(AttributionMode.DYNAMIC_SESSION),
            AttributionMode.DYNAMIC_SESSION,
        )
        self.assertIs(AttributionMode.coerce("auto_assign"), AttributionMode.AUTO_ASSIGN)
        self.assertIsNotNone(AttributionModeInput)

        for bad in (
            "",
            "EXPLICIT",
            "auto-assign",
            "dynamic-session",
            "unknown",
            " explicit",
            123,
            True,
            False,
            None,
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    AttributionMode.parse(bad)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    AttributionMode.coerce(bad)  # type: ignore[arg-type]

    def test_sidecar_config_and_wrappers_emit_attribution_flag(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"

        default_cfg = SidecarConfig.create(upstream, binary="/usr/bin/pgsim")
        self.assertIsNone(default_cfg.attribution)
        self.assertNotIn("--attribution", default_cfg.build_command())

        for mode in (
            AttributionMode.EXPLICIT,
            AttributionMode.DYNAMIC_SESSION,
            AttributionMode.AUTO_ASSIGN,
        ):
            with self.subTest(mode=mode):
                cfg = SidecarConfig.create(
                    upstream,
                    binary="/usr/bin/pgsim",
                    attribution=mode,
                )
                cmd = cfg.build_command()
                idx = cmd.index("--attribution")
                self.assertEqual(cmd[idx + 1], mode.value)

                replay_cfg = SidecarConfig.create(
                    upstream,
                    binary="/usr/bin/pgsim",
                    replay_trace="/tmp/in.trace",
                    attribution=mode.value,
                )
                rcmd = replay_cfg.build_command()
                ridx = rcmd.index("--attribution")
                self.assertEqual(rcmd[ridx + 1], mode.value)

        with self.assertRaises(ValueError):
            SidecarConfig.create(
                upstream,
                binary="/usr/bin/pgsim",
                attribution="auto-assign",  # type: ignore[arg-type]
            )

        with self.assertRaises(ValueError):
            ProxySidecar(
                upstream,
                binary="/usr/bin/pgsim",
                attribution="invalid",  # type: ignore[arg-type]
            )

        sync_sc = ProxySidecar(
            upstream,
            binary="/usr/bin/pgsim",
            attribution="dynamic_session",
        )
        self.assertIs(sync_sc.config.attribution, AttributionMode.DYNAMIC_SESSION)
        scmd = sync_sc.config.build_command()
        self.assertEqual(scmd[scmd.index("--attribution") + 1], "dynamic_session")

        sync_replay = ProxySidecar.replay(
            "/tmp/in.trace",
            upstream=upstream,
            binary="/usr/bin/pgsim",
            attribution=AttributionMode.AUTO_ASSIGN,
        )
        srcmd = sync_replay.config.build_command()
        self.assertEqual(srcmd[srcmd.index("--attribution") + 1], "auto_assign")

        async def check_async_and_helpers() -> None:
            captured_cfgs: list[SidecarConfig] = []

            async def _fake_from_config(cfg: SidecarConfig) -> Any:
                captured_cfgs.append(cfg)
                return object()

            with patch.object(AsyncProxySidecar, "from_config", _fake_from_config):
                await AsyncProxySidecar.start(
                    upstream,
                    binary="/usr/bin/pgsim",
                    attribution="dynamic_session",
                )
                await AsyncProxySidecar.replay(
                    "/tmp/in.trace",
                    upstream=upstream,
                    binary="/usr/bin/pgsim",
                    attribution=AttributionMode.AUTO_ASSIGN,
                )
            self.assertEqual(len(captured_cfgs), 2)
            self.assertIs(captured_cfgs[0].attribution, AttributionMode.DYNAMIC_SESSION)
            self.assertIs(captured_cfgs[1].attribution, AttributionMode.AUTO_ASSIGN)

            with self.assertRaises(ValueError):
                await AsyncProxySidecar.start(
                    upstream,
                    binary="/usr/bin/pgsim",
                    attribution="bogus",  # type: ignore[arg-type]
                )

        asyncio.run(check_async_and_helpers())

        captured_kwargs: list[dict[str, Any]] = []

        class _FakeSidecar:
            def __init__(self, up: str, **kwargs: Any) -> None:
                captured_kwargs.append({"upstream": up, **kwargs})

            def __enter__(self) -> _FakeSidecar:
                return self

            def __exit__(self, *args: object) -> None:
                return None

        with patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar):
            with pytest_helpers.pgsim_sidecar(
                upstream,
                attribution=AttributionMode.DYNAMIC_SESSION,
            ):
                pass
        self.assertIs(
            captured_kwargs[-1]["attribution"], AttributionMode.DYNAMIC_SESSION
        )

        fake_pytest = types.ModuleType("pytest")

        def _fake_fixture(*, scope: str = "function") -> Callable[[Any], Any]:
            def _wrap(fn: Any) -> Any:
                return fn

            return _wrap

        fake_pytest.fixture = _fake_fixture  # type: ignore[attr-defined]
        with (
            patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar),
            patch.object(
                pytest_helpers.importlib, "import_module", return_value=fake_pytest
            ),
        ):
            fixture_fn = pytest_helpers.make_sidecar_fixture(
                upstream,
                attribution="auto_assign",
            )
            gen = fixture_fn()
            next(gen)
            with self.assertRaises(StopIteration):
                next(gen)
        self.assertEqual(captured_kwargs[-1]["attribution"], "auto_assign")

    def test_all_runners_emit_and_validate_attribution(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        envelopes: dict[str, dict[str, Any]] = {
            "explore": {
                "schema_version": 1,
                "command": "explore",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "choices": [],
                    "observed_site_count": 0,
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "sweep": {
                "schema_version": 1,
                "command": "sweep",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "faults_tested": 0,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "fuzz": {
                "schema_version": 1,
                "command": "fuzz",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "runs_attempted": 1,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "shrink": {
                "schema_version": 1,
                "command": "shrink",
                "outcome": "reproduced",
                "duration_ms": 1,
                "data": {
                    "initial_size": 1,
                    "final_size": 1,
                    "evaluations": 1,
                    "workers": [],
                    "faults": [],
                    "preemptions": [],
                    "choices": [],
                },
            },
            "replay": {
                "schema_version": 1,
                "command": "replay",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "verify": {
                "schema_version": 1,
                "command": "verify",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "traces_replayed": 0,
                    "passed_count": 0,
                    "failed_count": 0,
                    "results": [],
                },
            },
        }

        calls: list[tuple[str, Callable[..., Any]]] = [
            ("explore", lambda **kw: explore(["app"], upstream=upstream, **kw)),
            ("sweep", lambda **kw: sweep(["app"], upstream=upstream, **kw)),
            ("fuzz", lambda **kw: fuzz(["app"], upstream=upstream, **kw)),
            (
                "shrink",
                lambda **kw: shrink("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "replay",
                lambda **kw: replay("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "verify",
                lambda **kw: verify("/tmp/traces", ["app"], upstream=upstream, **kw),
            ),
        ]

        for name, invoke in calls:
            recorded: list[list[str]] = []

            def _fake_run(cmd: list[str], **_kwargs: Any) -> tuple[int, dict[str, Any], str]:
                recorded.append(list(cmd))
                return 0, envelopes[name], ""

            with self.subTest(runner=name):
                with patch("pgsim.runner._run_cli_json", side_effect=_fake_run):
                    res_none = invoke(binary="/usr/bin/pgsim")
                    self.assertTrue(res_none.ok)
                    self.assertNotIn("--attribution", recorded[-1])

                    res_enum = invoke(
                        binary="/usr/bin/pgsim",
                        attribution=AttributionMode.DYNAMIC_SESSION,
                    )
                    self.assertTrue(res_enum.ok)
                    idx = recorded[-1].index("--attribution")
                    self.assertEqual(recorded[-1][idx + 1], "dynamic_session")

                    res_str = invoke(
                        binary="/usr/bin/pgsim",
                        attribution="auto_assign",
                    )
                    self.assertTrue(res_str.ok)
                    idx = recorded[-1].index("--attribution")
                    self.assertEqual(recorded[-1][idx + 1], "auto_assign")

                    before = len(recorded)
                    with self.assertRaises(ValueError):
                        invoke(binary="/usr/bin/pgsim", attribution="not_a_mode")
                    self.assertEqual(len(recorded), before)

    def test_worker_and_async_worker_bind_sql(self) -> None:
        sync_worker = Worker(7, object())  # type: ignore[arg-type]
        self.assertEqual(
            sync_worker.bind_tx_sql(),
            "SELECT set_config('application_name', 'pgsim:7', true)",
        )
        self.assertEqual(
            sync_worker.bind_session_sql(),
            "SELECT set_config('application_name', 'pgsim:7', false)",
        )

        async_worker = AsyncWorker(WorkerId(42), object())  # type: ignore[arg-type]
        self.assertEqual(
            async_worker.bind_tx_sql(),
            "SELECT set_config('application_name', 'pgsim:42', true)",
        )
        self.assertEqual(
            async_worker.bind_session_sql(),
            "SELECT set_config('application_name', 'pgsim:42', false)",
        )


class Wave3VirtualClockTests(unittest.TestCase):
    def test_clock_constants_and_exports(self) -> None:
        self.assertEqual(MIN_SIM_TIMESTAMP_MICROS, 0)
        self.assertEqual(MAX_SIM_TIMESTAMP_MICROS, 253_402_300_799_999_999)
        self.assertEqual(
            VIRTUAL_CLOCK_SEARCH_PATH_SQL,
            'SET search_path = pgsim_clock, "$user", public, pg_catalog;',
        )
        self.assertEqual(PROTOCOL_MIN_SIM_TIMESTAMP_MICROS, MIN_SIM_TIMESTAMP_MICROS)
        self.assertEqual(PROTOCOL_MAX_SIM_TIMESTAMP_MICROS, MAX_SIM_TIMESTAMP_MICROS)
        self.assertEqual(
            PROTOCOL_VIRTUAL_CLOCK_SEARCH_PATH_SQL,
            VIRTUAL_CLOCK_SEARCH_PATH_SQL,
        )

    def test_clock_rpc_framing_decoding_and_validation(self) -> None:
        max_u64 = (1 << 64) - 1

        self.assertEqual(encode_request_line(ClockNowRequest()), b'{"op":"clock_now"}\n')
        self.assertEqual(
            encode_request_line(AdvanceClockRequest(delta_us=0)),
            b'{"op":"advance_clock","delta_us":0}\n',
        )
        self.assertEqual(
            encode_request_line(AdvanceClockRequest(delta_us=max_u64)),
            f'{{"op":"advance_clock","delta_us":{max_u64}}}\n'.encode("utf-8"),
        )
        self.assertEqual(
            encode_request_line(AdvanceClockRequest(delta_us=500, worker=WorkerId(3))),
            b'{"op":"advance_clock","worker":3,"delta_us":500}\n',
        )

        for bad_delta in (-1, max_u64 + 1, True, False, 1.5, "10", None):
            with self.subTest(bad_delta=bad_delta):
                with self.assertRaises(ValueError):
                    AdvanceClockRequest(delta_us=bad_delta)  # type: ignore[arg-type]

        with self.assertRaises(ValueError):
            AdvanceClockRequest(delta_us=10, worker=3)  # type: ignore[arg-type]

        for valid_ts in (MIN_SIM_TIMESTAMP_MICROS, 1_700_000_000_000_000, MAX_SIM_TIMESTAMP_MICROS):
            with self.subTest(valid_ts=valid_ts):
                resp = decode_response_line(
                    f'{{"status":"clock","now_us":{valid_ts}}}\n'.encode("utf-8"),
                    DEFAULT_MAX_LINE_BYTES,
                )
                self.assertEqual(resp, ClockResponse(now_us=valid_ts))
                self.assertEqual(expect_clock(resp), valid_ts)

        for bad_ts in (-1, MAX_SIM_TIMESTAMP_MICROS + 1, True, False, 1.5, "0", None):
            with self.subTest(bad_ts=bad_ts):
                with self.assertRaises(ValueError):
                    ClockResponse(now_us=bad_ts)  # type: ignore[arg-type]
                with self.assertRaises(ControlRpcError):
                    decode_response_line(
                        json.dumps({"status": "clock", "now_us": bad_ts}).encode("utf-8") + b"\n",
                        DEFAULT_MAX_LINE_BYTES,
                    )

        for bad_payload in (
            {"status": "clock"},
            {"status": "clock", "now_us": 0, "extra": 1},
        ):
            with self.subTest(bad_payload=bad_payload):
                with self.assertRaises(ControlRpcError):
                    decode_response_line(
                        json.dumps(bad_payload).encode("utf-8") + b"\n",
                        DEFAULT_MAX_LINE_BYTES,
                    )

        with self.assertRaises(ControlRpcError) as err_ctx:
            expect_clock(ErrorResponse(message="virtual clock disabled"))
        self.assertEqual(err_ctx.exception.status_code, "error")

        with self.assertRaises(ControlRpcError) as mismatch_ctx:
            expect_clock(OkResponse())
        self.assertEqual(mismatch_ctx.exception.status_code, "unexpected_status")

    def test_rpc_client_and_worker_clock_methods_sync_and_async(self) -> None:
        clock_state = {"now_us": 1_700_000_000_000_000}

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            op = req.get("op")
            if op == "clock_now":
                return {"status": "clock", "now_us": clock_state["now_us"]}
            if op == "advance_clock":
                delta_us = req["delta_us"]
                clock_state["now_us"] += delta_us
                return {"status": "clock", "now_us": clock_state["now_us"]}
            if op == "register":
                return {"status": "ok"}
            return {"status": "error", "message": f"unexpected op: {op}"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                self.assertEqual(rpc.clock_now(), 1_700_000_000_000_000)
                self.assertEqual(rpc.advance_clock(0), 1_700_000_000_000_000)
                self.assertEqual(rpc.advance_clock(250), 1_700_000_000_000_250)
                self.assertEqual(
                    rpc.advance_clock(750, worker_id=2),
                    1_700_000_000_001_000,
                )

                worker = Worker(5, rpc)
                worker.register()
                self.assertEqual(
                    worker.virtual_clock_search_path_sql(),
                    VIRTUAL_CLOCK_SEARCH_PATH_SQL,
                )
                self.assertEqual(worker.clock_now(), 1_700_000_000_001_000)
                self.assertEqual(worker.advance_clock(5_000), 1_700_000_000_006_000)

            async def _exercise_async() -> None:
                async with await AsyncControlRpcClient.from_addr(server.addr) as arpc:
                    self.assertEqual(await arpc.clock_now(), 1_700_000_000_006_000)
                    self.assertEqual(await arpc.advance_clock(0), 1_700_000_000_006_000)
                    self.assertEqual(
                        await arpc.advance_clock(400, worker_id=WorkerId(9)),
                        1_700_000_000_006_400,
                    )

                    aworker = AsyncWorker(8, arpc)
                    await aworker.register()
                    self.assertEqual(
                        aworker.virtual_clock_search_path_sql(),
                        VIRTUAL_CLOCK_SEARCH_PATH_SQL,
                    )
                    self.assertEqual(await aworker.clock_now(), 1_700_000_000_006_400)
                    self.assertEqual(
                        await aworker.advance_clock(600),
                        1_700_000_000_007_000,
                    )

            asyncio.run(_exercise_async())

        advance_reqs = [r for r in server.requests if r.get("op") == "advance_clock"]
        self.assertEqual(
            advance_reqs,
            [
                {"op": "advance_clock", "delta_us": 0},
                {"op": "advance_clock", "delta_us": 250},
                {"op": "advance_clock", "worker": 2, "delta_us": 750},
                {"op": "advance_clock", "worker": 5, "delta_us": 5_000},
                {"op": "advance_clock", "delta_us": 0},
                {"op": "advance_clock", "worker": 9, "delta_us": 400},
                {"op": "advance_clock", "worker": 8, "delta_us": 600},
            ],
        )

    def test_sidecar_config_and_wrappers_emit_and_validate_clock_flags(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        max_u64 = (1 << 64) - 1

        default_cfg = SidecarConfig.create(upstream, binary="/usr/bin/pgsim")
        self.assertIsNone(default_cfg.clock_initial_us)
        self.assertIsNone(default_cfg.clock_step_us)
        self.assertNotIn("--clock-initial-us", default_cfg.build_command())
        self.assertNotIn("--clock-step-us", default_cfg.build_command())

        zero_cfg = SidecarConfig.create(
            upstream,
            binary="/usr/bin/pgsim",
            clock_initial_us=0,
            clock_step_us=0,
        )
        zero_cmd = zero_cfg.build_command()
        self.assertEqual(zero_cmd[zero_cmd.index("--clock-initial-us") + 1], "0")
        self.assertEqual(zero_cmd[zero_cmd.index("--clock-step-us") + 1], "0")

        max_cfg = SidecarConfig.create(
            upstream,
            binary="/usr/bin/pgsim",
            replay_trace="/tmp/in.trace",
            clock_initial_us=MAX_SIM_TIMESTAMP_MICROS,
            clock_step_us=max_u64,
        )
        max_cmd = max_cfg.build_command()
        self.assertEqual(
            max_cmd[max_cmd.index("--clock-initial-us") + 1],
            str(MAX_SIM_TIMESTAMP_MICROS),
        )
        self.assertEqual(
            max_cmd[max_cmd.index("--clock-step-us") + 1],
            str(max_u64),
        )

        replay_sidecar = ProxySidecar.replay(
            "/tmp/in.trace",
            upstream=upstream,
            binary="/usr/bin/pgsim",
            clock_initial_us=0,
            clock_step_us=1_000,
        )
        rcmd = replay_sidecar.config.build_command()
        self.assertEqual(rcmd[rcmd.index("--clock-initial-us") + 1], "0")
        self.assertEqual(rcmd[rcmd.index("--clock-step-us") + 1], "1000")

        for bad_initial in (-1, MAX_SIM_TIMESTAMP_MICROS + 1, True, False, 1.0, "0"):
            with self.subTest(bad_initial=bad_initial):
                with self.assertRaises(ValueError):
                    SidecarConfig.create(
                        upstream,
                        binary="/usr/bin/pgsim",
                        clock_initial_us=bad_initial,  # type: ignore[arg-type]
                    )

        for bad_step in (-1, max_u64 + 1, True, False, 1.0, "0"):
            with self.subTest(bad_step=bad_step):
                with self.assertRaises(ValueError):
                    SidecarConfig.create(
                        upstream,
                        binary="/usr/bin/pgsim",
                        clock_step_us=bad_step,  # type: ignore[arg-type]
                    )

        # AsyncProxySidecar.start & .replay forward clock kwargs into SidecarConfig.
        captured_configs: list[SidecarConfig] = []

        async def _fake_from_config(cls: Any, config: SidecarConfig) -> str:
            captured_configs.append(config)
            return "started"

        with patch.object(
            AsyncProxySidecar, "from_config", classmethod(_fake_from_config)
        ):
            asyncio.run(
                AsyncProxySidecar.start(
                    upstream,
                    binary="/usr/bin/pgsim",
                    clock_initial_us=0,
                    clock_step_us=500,
                )
            )
            asyncio.run(
                AsyncProxySidecar.replay(
                    "/tmp/in.trace",
                    upstream=upstream,
                    binary="/usr/bin/pgsim",
                    clock_initial_us=100,
                    clock_step_us=0,
                )
            )
        self.assertEqual(captured_configs[0].clock_initial_us, 0)
        self.assertEqual(captured_configs[0].clock_step_us, 500)
        self.assertEqual(captured_configs[1].clock_initial_us, 100)
        self.assertEqual(captured_configs[1].clock_step_us, 0)

        # pytest_helpers forward clock kwargs and advertise VerifyOptions keys.
        self.assertIn("clock_initial_us", pytest_helpers.VerifyOptions.__annotations__)
        self.assertIn("clock_step_us", pytest_helpers.VerifyOptions.__annotations__)

        captured_kwargs: list[dict[str, Any]] = []

        class _FakeSidecar:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                captured_kwargs.append(kwargs)

            def __enter__(self) -> _FakeSidecar:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        with patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar):
            with pytest_helpers.pgsim_sidecar(
                upstream,
                clock_initial_us=0,
                clock_step_us=0,
            ):
                pass
        self.assertEqual(captured_kwargs[-1]["clock_initial_us"], 0)
        self.assertEqual(captured_kwargs[-1]["clock_step_us"], 0)

        fake_pytest = types.ModuleType("pytest")

        def _fake_fixture(*, scope: str = "function") -> Callable[[Any], Any]:
            def _wrap(fn: Any) -> Any:
                return fn

            return _wrap

        fake_pytest.fixture = _fake_fixture  # type: ignore[attr-defined]
        with (
            patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar),
            patch.object(
                pytest_helpers.importlib, "import_module", return_value=fake_pytest
            ),
        ):
            fixture_fn = pytest_helpers.make_sidecar_fixture(
                upstream,
                clock_initial_us=0,
                clock_step_us=42,
            )
            gen = fixture_fn()
            next(gen)
            with self.assertRaises(StopIteration):
                next(gen)
        self.assertEqual(captured_kwargs[-1]["clock_initial_us"], 0)
        self.assertEqual(captured_kwargs[-1]["clock_step_us"], 42)

    def test_all_runners_emit_and_validate_clock_flags(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        max_u64 = (1 << 64) - 1
        envelopes: dict[str, dict[str, Any]] = {
            "explore": {
                "schema_version": 1,
                "command": "explore",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "choices": [],
                    "observed_site_count": 0,
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "sweep": {
                "schema_version": 1,
                "command": "sweep",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "faults_tested": 0,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "fuzz": {
                "schema_version": 1,
                "command": "fuzz",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "runs_attempted": 1,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "shrink": {
                "schema_version": 1,
                "command": "shrink",
                "outcome": "reproduced",
                "duration_ms": 1,
                "data": {
                    "initial_size": 1,
                    "final_size": 1,
                    "evaluations": 1,
                    "workers": [],
                    "faults": [],
                    "preemptions": [],
                    "choices": [],
                },
            },
            "replay": {
                "schema_version": 1,
                "command": "replay",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "verify": {
                "schema_version": 1,
                "command": "verify",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "traces_replayed": 0,
                    "passed_count": 0,
                    "failed_count": 0,
                    "results": [],
                },
            },
        }

        calls: list[tuple[str, Callable[..., Any]]] = [
            ("explore", lambda **kw: explore(["app"], upstream=upstream, **kw)),
            ("sweep", lambda **kw: sweep(["app"], upstream=upstream, **kw)),
            ("fuzz", lambda **kw: fuzz(["app"], upstream=upstream, **kw)),
            (
                "shrink",
                lambda **kw: shrink("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "replay",
                lambda **kw: replay("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "verify",
                lambda **kw: verify("/tmp/traces", ["app"], upstream=upstream, **kw),
            ),
        ]

        for name, invoke in calls:
            recorded: list[list[str]] = []

            def _fake_run(cmd: list[str], **_kwargs: Any) -> tuple[int, dict[str, Any], str]:
                recorded.append(list(cmd))
                return 0, envelopes[name], ""

            with self.subTest(runner=name):
                with patch("pgsim.runner._run_cli_json", side_effect=_fake_run):
                    res_none = invoke(binary="/usr/bin/pgsim")
                    self.assertTrue(res_none.ok)
                    self.assertNotIn("--clock-initial-us", recorded[-1])
                    self.assertNotIn("--clock-step-us", recorded[-1])

                    # Explicit 0 must be emitted (must not be dropped by truthiness).
                    res_zero = invoke(
                        binary="/usr/bin/pgsim",
                        clock_initial_us=0,
                        clock_step_us=0,
                    )
                    self.assertTrue(res_zero.ok)
                    self.assertEqual(
                        recorded[-1][recorded[-1].index("--clock-initial-us") + 1],
                        "0",
                    )
                    self.assertEqual(
                        recorded[-1][recorded[-1].index("--clock-step-us") + 1],
                        "0",
                    )

                    res_max = invoke(
                        binary="/usr/bin/pgsim",
                        clock_initial_us=MAX_SIM_TIMESTAMP_MICROS,
                        clock_step_us=max_u64,
                    )
                    self.assertTrue(res_max.ok)
                    self.assertEqual(
                        recorded[-1][recorded[-1].index("--clock-initial-us") + 1],
                        str(MAX_SIM_TIMESTAMP_MICROS),
                    )
                    self.assertEqual(
                        recorded[-1][recorded[-1].index("--clock-step-us") + 1],
                        str(max_u64),
                    )

                    before = len(recorded)
                    for bad_val in (True, False, 1.5, "0"):
                        with self.assertRaises(TypeError):
                            invoke(binary="/usr/bin/pgsim", clock_initial_us=bad_val)
                        with self.assertRaises(TypeError):
                            invoke(binary="/usr/bin/pgsim", clock_step_us=bad_val)
                    for bad_init in (-1, MAX_SIM_TIMESTAMP_MICROS + 1):
                        with self.assertRaises(ValueError):
                            invoke(binary="/usr/bin/pgsim", clock_initial_us=bad_init)
                    for bad_step in (-1, max_u64 + 1):
                        with self.assertRaises(ValueError):
                            invoke(binary="/usr/bin/pgsim", clock_step_us=bad_step)
                    self.assertEqual(len(recorded), before)

    def test_upstream_tls_mode_parse_coerce_and_rejection(self) -> None:
        self.assertEqual(UpstreamTlsMode.DISABLED.value, "disabled")
        self.assertEqual(UpstreamTlsMode.REQUIRE.value, "require")
        self.assertEqual(UpstreamTlsMode.VERIFY_CA.value, "verify_ca")
        self.assertEqual(UpstreamTlsMode.VERIFY_FULL.value, "verify_full")
        self.assertIs(UpstreamTlsMode.parse("disabled"), UpstreamTlsMode.DISABLED)
        self.assertIs(UpstreamTlsMode.parse("require"), UpstreamTlsMode.REQUIRE)
        self.assertIs(UpstreamTlsMode.parse("verify_ca"), UpstreamTlsMode.VERIFY_CA)
        self.assertIs(UpstreamTlsMode.parse("verify_full"), UpstreamTlsMode.VERIFY_FULL)
        self.assertIs(
            UpstreamTlsMode.coerce(UpstreamTlsMode.VERIFY_FULL),
            UpstreamTlsMode.VERIFY_FULL,
        )
        self.assertIs(UpstreamTlsMode.coerce("verify_ca"), UpstreamTlsMode.VERIFY_CA)
        self.assertIsNotNone(UpstreamTlsModeInput)

        for bad in (
            "",
            "verify-ca",
            "verify-full",
            "VERIFY_FULL",
            "prefer",
            "allow",
            "invalid",
            123,
            True,
            None,
        ):
            with self.subTest(bad=bad):
                with self.assertRaises(ValueError):
                    UpstreamTlsMode.parse(bad)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    UpstreamTlsMode.coerce(bad)  # type: ignore[arg-type]

    def test_sidecar_config_and_wrappers_emit_and_validate_tls_flags(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        ep = PostgresEndpoint.parse(upstream)

        default_cfg = SidecarConfig.create(upstream, binary="/usr/bin/pgsim")
        self.assertIsNone(default_cfg.upstream_tls)
        self.assertIsNone(default_cfg.upstream_ca_cert)
        self.assertIsNone(default_cfg.client_tls_cert)
        self.assertIsNone(default_cfg.client_tls_key)
        default_cmd = default_cfg.build_command()
        for flag in (
            "--upstream-tls",
            "--upstream-ca-cert",
            "--client-tls-cert",
            "--client-tls-key",
        ):
            self.assertNotIn(flag, default_cmd)

        for mode in (
            UpstreamTlsMode.DISABLED,
            UpstreamTlsMode.REQUIRE,
            UpstreamTlsMode.VERIFY_CA,
            UpstreamTlsMode.VERIFY_FULL,
        ):
            with self.subTest(mode=mode):
                cfg = SidecarConfig.create(
                    upstream,
                    binary="/usr/bin/pgsim",
                    upstream_tls=mode,
                )
                self.assertIs(cfg.upstream_tls, mode)
                cmd = cfg.build_command()
                self.assertEqual(cmd[cmd.index("--upstream-tls") + 1], mode.value)
                self.assertNotIn("--upstream-ca-cert", cmd)

        full_cfg = SidecarConfig.create(
            upstream,
            binary="/usr/bin/pgsim",
            upstream_tls="verify_full",
            upstream_ca_cert=Path("/etc/ssl/ca.pem"),
            client_tls_cert=Path("/etc/ssl/server.crt"),
            client_tls_key="/etc/ssl/server.key",
        )
        self.assertIs(full_cfg.upstream_tls, UpstreamTlsMode.VERIFY_FULL)
        self.assertEqual(full_cfg.upstream_ca_cert, "/etc/ssl/ca.pem")
        self.assertEqual(full_cfg.client_tls_cert, "/etc/ssl/server.crt")
        self.assertEqual(full_cfg.client_tls_key, "/etc/ssl/server.key")
        full_cmd = full_cfg.build_command()
        self.assertEqual(full_cmd[full_cmd.index("--upstream-tls") + 1], "verify_full")
        self.assertEqual(
            full_cmd[full_cmd.index("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem"
        )
        self.assertEqual(
            full_cmd[full_cmd.index("--client-tls-cert") + 1], "/etc/ssl/server.crt"
        )
        self.assertEqual(
            full_cmd[full_cmd.index("--client-tls-key") + 1], "/etc/ssl/server.key"
        )

        # Direct SidecarConfig construction enforces the same invariants.
        direct_cfg = SidecarConfig(
            upstream=ep,
            binary="/usr/bin/pgsim",
            upstream_tls="verify_ca",  # type: ignore[arg-type]
            upstream_ca_cert=Path("/etc/ssl/ca.pem"),  # type: ignore[arg-type]
            client_tls_cert=Path("/etc/ssl/server.crt"),  # type: ignore[arg-type]
            client_tls_key="/etc/ssl/server.key",
        )
        self.assertIs(direct_cfg.upstream_tls, UpstreamTlsMode.VERIFY_CA)
        self.assertEqual(direct_cfg.upstream_ca_cert, "/etc/ssl/ca.pem")

        with self.assertRaisesRegex(ValueError, "upstream_ca_cert"):
            SidecarConfig(
                upstream=ep,
                binary="/usr/bin/pgsim",
                upstream_tls=UpstreamTlsMode.DISABLED,
                upstream_ca_cert="/etc/ssl/ca.pem",
            )
        with self.assertRaisesRegex(ValueError, "client_tls_key"):
            SidecarConfig(
                upstream=ep,
                binary="/usr/bin/pgsim",
                client_tls_cert="/etc/ssl/server.crt",
            )

        invalid_cases: list[tuple[str, dict[str, Any], type[Exception]]] = [
            ("unknown_mode", {"upstream_tls": "verify-full"}, ValueError),
            ("ca_unset", {"upstream_ca_cert": "ca.pem"}, ValueError),
            (
                "ca_disabled",
                {"upstream_tls": "disabled", "upstream_ca_cert": "ca.pem"},
                ValueError,
            ),
            (
                "ca_require",
                {"upstream_tls": "require", "upstream_ca_cert": "ca.pem"},
                ValueError,
            ),
            ("cert_only", {"client_tls_cert": "cert.pem"}, ValueError),
            ("key_only", {"client_tls_key": "key.pem"}, ValueError),
            (
                "ca_empty",
                {"upstream_tls": "verify_ca", "upstream_ca_cert": ""},
                ValueError,
            ),
            (
                "ca_whitespace",
                {"upstream_tls": "verify_ca", "upstream_ca_cert": "   \t"},
                ValueError,
            ),
            (
                "ca_leading_dash",
                {"upstream_tls": "verify_ca", "upstream_ca_cert": "-ca.pem"},
                ValueError,
            ),
            (
                "cert_empty",
                {"client_tls_cert": "", "client_tls_key": "key.pem"},
                ValueError,
            ),
            (
                "cert_whitespace",
                {"client_tls_cert": "  ", "client_tls_key": "key.pem"},
                ValueError,
            ),
            (
                "cert_leading_dash",
                {"client_tls_cert": "--cert.pem", "client_tls_key": "key.pem"},
                ValueError,
            ),
            (
                "key_empty",
                {"client_tls_cert": "cert.pem", "client_tls_key": ""},
                ValueError,
            ),
            (
                "key_whitespace",
                {"client_tls_cert": "cert.pem", "client_tls_key": " \n "},
                ValueError,
            ),
            (
                "key_leading_dash",
                {"client_tls_cert": "cert.pem", "client_tls_key": "-key.pem"},
                ValueError,
            ),
            (
                "ca_bytes",
                {"upstream_tls": "verify_ca", "upstream_ca_cert": b"ca.pem"},
                TypeError,
            ),
            (
                "cert_bytes",
                {"client_tls_cert": b"cert.pem", "client_tls_key": "key.pem"},
                TypeError,
            ),
            (
                "key_bytes",
                {"client_tls_cert": "cert.pem", "client_tls_key": b"key.pem"},
                TypeError,
            ),
        ]
        for label, kwargs, exc_type in invalid_cases:
            with self.subTest(invalid=label):
                with self.assertRaises(exc_type):
                    SidecarConfig.create(upstream, binary="/usr/bin/pgsim", **kwargs)

        # ProxySidecar & ProxySidecar.replay forward TLS kwargs.
        sync_sc = ProxySidecar(
            upstream,
            binary="/usr/bin/pgsim",
            upstream_tls="verify_ca",
            upstream_ca_cert="ca.pem",
            client_tls_cert="cert.pem",
            client_tls_key="key.pem",
        )
        scmd = sync_sc.config.build_command()
        self.assertEqual(scmd[scmd.index("--upstream-tls") + 1], "verify_ca")
        self.assertEqual(scmd[scmd.index("--upstream-ca-cert") + 1], "ca.pem")
        self.assertEqual(scmd[scmd.index("--client-tls-cert") + 1], "cert.pem")
        self.assertEqual(scmd[scmd.index("--client-tls-key") + 1], "key.pem")

        replay_sc = ProxySidecar.replay(
            "/tmp/in.trace",
            upstream=upstream,
            binary="/usr/bin/pgsim",
            upstream_tls=UpstreamTlsMode.REQUIRE,
            client_tls_cert="cert.pem",
            client_tls_key="key.pem",
        )
        rcmd = replay_sc.config.build_command()
        self.assertEqual(rcmd[rcmd.index("--upstream-tls") + 1], "require")
        self.assertNotIn("--upstream-ca-cert", rcmd)
        self.assertEqual(rcmd[rcmd.index("--client-tls-cert") + 1], "cert.pem")
        self.assertEqual(rcmd[rcmd.index("--client-tls-key") + 1], "key.pem")

        # AsyncProxySidecar.start & .replay forward TLS kwargs into SidecarConfig.
        captured_configs: list[SidecarConfig] = []

        async def _fake_from_config(cls: Any, config: SidecarConfig) -> str:
            captured_configs.append(config)
            return "started"

        with patch.object(
            AsyncProxySidecar, "from_config", classmethod(_fake_from_config)
        ):
            asyncio.run(
                AsyncProxySidecar.start(
                    upstream,
                    binary="/usr/bin/pgsim",
                    upstream_tls="verify_full",
                    upstream_ca_cert="ca.pem",
                    client_tls_cert="cert.pem",
                    client_tls_key="key.pem",
                )
            )
            asyncio.run(
                AsyncProxySidecar.replay(
                    "/tmp/in.trace",
                    upstream=upstream,
                    binary="/usr/bin/pgsim",
                    upstream_tls=UpstreamTlsMode.VERIFY_CA,
                    upstream_ca_cert=Path("ca2.pem"),
                )
            )
        self.assertIs(captured_configs[0].upstream_tls, UpstreamTlsMode.VERIFY_FULL)
        self.assertEqual(captured_configs[0].upstream_ca_cert, "ca.pem")
        self.assertEqual(captured_configs[0].client_tls_cert, "cert.pem")
        self.assertEqual(captured_configs[0].client_tls_key, "key.pem")
        self.assertIs(captured_configs[1].upstream_tls, UpstreamTlsMode.VERIFY_CA)
        self.assertEqual(captured_configs[1].upstream_ca_cert, "ca2.pem")
        self.assertIsNone(captured_configs[1].client_tls_cert)
        self.assertIsNone(captured_configs[1].client_tls_key)

        # pytest_helpers forward TLS kwargs and advertise VerifyOptions keys.
        for key in (
            "upstream_tls",
            "upstream_ca_cert",
            "client_tls_cert",
            "client_tls_key",
        ):
            self.assertIn(key, pytest_helpers.VerifyOptions.__annotations__)

        captured_kwargs: list[dict[str, Any]] = []

        class _FakeSidecar:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                captured_kwargs.append(kwargs)

            def __enter__(self) -> _FakeSidecar:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        with patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar):
            with pytest_helpers.pgsim_sidecar(
                upstream,
                upstream_tls="verify_full",
                upstream_ca_cert="ca.pem",
                client_tls_cert="cert.pem",
                client_tls_key="key.pem",
            ):
                pass
        self.assertEqual(captured_kwargs[-1]["upstream_tls"], "verify_full")
        self.assertEqual(captured_kwargs[-1]["upstream_ca_cert"], "ca.pem")
        self.assertEqual(captured_kwargs[-1]["client_tls_cert"], "cert.pem")
        self.assertEqual(captured_kwargs[-1]["client_tls_key"], "key.pem")

        fake_pytest = types.ModuleType("pytest")

        def _fake_fixture(*, scope: str = "function") -> Callable[[Any], Any]:
            def _wrap(fn: Any) -> Any:
                return fn

            return _wrap

        fake_pytest.fixture = _fake_fixture  # type: ignore[attr-defined]
        with (
            patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar),
            patch.object(
                pytest_helpers.importlib, "import_module", return_value=fake_pytest
            ),
        ):
            fixture_fn = pytest_helpers.make_sidecar_fixture(
                upstream,
                upstream_tls=UpstreamTlsMode.REQUIRE,
                client_tls_cert="cert.pem",
                client_tls_key="key.pem",
            )
            gen = fixture_fn()
            next(gen)
            with self.assertRaises(StopIteration):
                next(gen)
        self.assertIs(captured_kwargs[-1]["upstream_tls"], UpstreamTlsMode.REQUIRE)
        self.assertIsNone(captured_kwargs[-1]["upstream_ca_cert"])
        self.assertEqual(captured_kwargs[-1]["client_tls_cert"], "cert.pem")
        self.assertEqual(captured_kwargs[-1]["client_tls_key"], "key.pem")

    def test_all_runners_emit_and_validate_tls_flags(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        envelopes: dict[str, dict[str, Any]] = {
            "explore": {
                "schema_version": 1,
                "command": "explore",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "choices": [],
                    "observed_site_count": 0,
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "sweep": {
                "schema_version": 1,
                "command": "sweep",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "faults_tested": 0,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "fuzz": {
                "schema_version": 1,
                "command": "fuzz",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "runs_attempted": 1,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "shrink": {
                "schema_version": 1,
                "command": "shrink",
                "outcome": "reproduced",
                "duration_ms": 1,
                "data": {
                    "initial_size": 1,
                    "final_size": 1,
                    "evaluations": 1,
                    "workers": [],
                    "faults": [],
                    "preemptions": [],
                    "choices": [],
                },
            },
            "replay": {
                "schema_version": 1,
                "command": "replay",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "verify": {
                "schema_version": 1,
                "command": "verify",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "traces_replayed": 0,
                    "passed_count": 0,
                    "failed_count": 0,
                    "results": [],
                },
            },
        }

        calls: list[tuple[str, Callable[..., Any]]] = [
            ("explore", lambda **kw: explore(["app"], upstream=upstream, **kw)),
            ("sweep", lambda **kw: sweep(["app"], upstream=upstream, **kw)),
            ("fuzz", lambda **kw: fuzz(["app"], upstream=upstream, **kw)),
            (
                "shrink",
                lambda **kw: shrink("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "replay",
                lambda **kw: replay("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "verify",
                lambda **kw: verify("/tmp/traces", ["app"], upstream=upstream, **kw),
            ),
        ]

        for name, invoke in calls:
            recorded: list[list[str]] = []

            def _fake_run(cmd: list[str], **_kwargs: Any) -> tuple[int, dict[str, Any], str]:
                recorded.append(list(cmd))
                return 0, envelopes[name], ""

            with self.subTest(runner=name):
                with patch("pgsim.runner._run_cli_json", side_effect=_fake_run):
                    res_none = invoke(binary="/usr/bin/pgsim")
                    self.assertTrue(res_none.ok)
                    for flag in (
                        "--upstream-tls",
                        "--upstream-ca-cert",
                        "--client-tls-cert",
                        "--client-tls-key",
                    ):
                        self.assertNotIn(flag, recorded[-1])

                    res_all = invoke(
                        binary="/usr/bin/pgsim",
                        upstream_tls=UpstreamTlsMode.VERIFY_FULL,
                        upstream_ca_cert=Path("/etc/ssl/ca.pem"),
                        client_tls_cert="/etc/ssl/server.crt",
                        client_tls_key=Path("/etc/ssl/server.key"),
                    )
                    self.assertTrue(res_all.ok)
                    cmd = recorded[-1]
                    self.assertEqual(cmd[cmd.index("--upstream-tls") + 1], "verify_full")
                    self.assertEqual(
                        cmd[cmd.index("--upstream-ca-cert") + 1], "/etc/ssl/ca.pem"
                    )
                    self.assertEqual(
                        cmd[cmd.index("--client-tls-cert") + 1], "/etc/ssl/server.crt"
                    )
                    self.assertEqual(
                        cmd[cmd.index("--client-tls-key") + 1], "/etc/ssl/server.key"
                    )

                    res_disabled = invoke(
                        binary="/usr/bin/pgsim",
                        upstream_tls="disabled",
                    )
                    self.assertTrue(res_disabled.ok)
                    self.assertEqual(
                        recorded[-1][recorded[-1].index("--upstream-tls") + 1],
                        "disabled",
                    )

                    before = len(recorded)
                    for bad_kwargs in (
                        {"upstream_tls": "bogus"},
                        {"upstream_ca_cert": "ca.pem"},
                        {"upstream_tls": "disabled", "upstream_ca_cert": "ca.pem"},
                        {"upstream_tls": "require", "upstream_ca_cert": "ca.pem"},
                        {"client_tls_cert": "cert.pem"},
                        {"client_tls_key": "key.pem"},
                        {"upstream_tls": "verify_ca", "upstream_ca_cert": "  "},
                        {"upstream_tls": "verify_ca", "upstream_ca_cert": "-ca.pem"},
                        {"client_tls_cert": "-cert.pem", "client_tls_key": "key.pem"},
                        {"client_tls_cert": "cert.pem", "client_tls_key": "   "},
                    ):
                        with self.assertRaises(ValueError):
                            invoke(binary="/usr/bin/pgsim", **bad_kwargs)
                    self.assertEqual(len(recorded), before)

class Wave5ExternalEffectsTests(unittest.TestCase):
    def test_external_fault_enum_and_effect_label_validation(self) -> None:
        self.assertEqual(ExternalFault.TIMEOUT.value, "timeout")
        self.assertEqual(ExternalFault.UNAVAILABLE.value, "unavailable")
        self.assertEqual(ExternalFault.AMBIGUOUS_OUTCOME.value, "ambiguous_outcome")
        self.assertIs(ExternalFault.parse("timeout"), ExternalFault.TIMEOUT)
        self.assertIs(ExternalFault.parse("unavailable"), ExternalFault.UNAVAILABLE)
        self.assertIs(
            ExternalFault.parse("ambiguous_outcome"),
            ExternalFault.AMBIGUOUS_OUTCOME,
        )
        self.assertIs(
            ExternalFault.coerce(ExternalFault.TIMEOUT), ExternalFault.TIMEOUT
        )
        self.assertIs(
            ExternalFault.coerce("ambiguous_outcome"),
            ExternalFault.AMBIGUOUS_OUTCOME,
        )

        for bad in (
            "",
            "TIMEOUT",
            "ambiguous-outcome",
            "unknown",
            "disconnect",
            123,
            True,
            None,
        ):
            with self.subTest(bad_fault=bad):
                with self.assertRaises(ValueError):
                    ExternalFault.parse(bad)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    ExternalFault.coerce(bad)  # type: ignore[arg-type]

        self.assertEqual(MAX_EFFECT_LABEL_BYTES, MAX_CHECKPOINT_LABEL_BYTES)
        self.assertEqual(MAX_EFFECT_LABEL_BYTES, 128)
        self.assertEqual(EffectLabel.parse("stripe:charge").value, "stripe:charge")
        self.assertEqual(validate_effect_label("webhook_send"), "webhook_send")
        parsed_label = EffectLabel.parse("email")
        self.assertIs(EffectLabel.coerce(parsed_label), parsed_label)
        self.assertEqual(EffectLabel.coerce("email"), parsed_label)
        exact_128 = "a" * MAX_EFFECT_LABEL_BYTES
        self.assertEqual(EffectLabel.parse(exact_128).value, exact_128)
        exact_128_utf8 = "é" * (MAX_EFFECT_LABEL_BYTES // 2)
        self.assertEqual(len(exact_128_utf8.encode("utf-8")), MAX_EFFECT_LABEL_BYTES)
        self.assertEqual(EffectLabel.parse(exact_128_utf8).value, exact_128_utf8)

        overflow_utf8 = "é" * (MAX_EFFECT_LABEL_BYTES // 2 + 1)
        for bad_label in (
            "",
            "a\x00b",
            "a\nb",
            "a\rb",
            "a\tb",
            "a\x1fb",
            "a\x7fb",
            "x" * (MAX_EFFECT_LABEL_BYTES + 1),
            overflow_utf8,
            123,
            b"bytes",
            None,
        ):
            with self.subTest(bad_label=bad_label):
                with self.assertRaises(ValueError):
                    EffectLabel.parse(bad_label)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    validate_effect_label(bad_label)  # type: ignore[arg-type]
                with self.assertRaises(ValueError):
                    CheckpointLabel.parse(bad_label)  # type: ignore[arg-type]

    def test_external_step_framing_decoding_and_expect(self) -> None:
        encoded = encode_request_line(
            ExternalStepRequest(worker=WorkerId(3), label=EffectLabel("pay_api"))
        )
        self.assertEqual(
            json.loads(encoded.decode("utf-8")),
            {"op": "external_step", "worker": 3, "label": "pay_api"},
        )
        self.assertTrue(encoded.endswith(b"\n"))

        resp_omitted = decode_response_line(
            b'{"status":"external_step"}\n', DEFAULT_MAX_LINE_BYTES
        )
        self.assertEqual(resp_omitted, ExternalStepResponse(fault=None))
        self.assertIsNone(expect_external_step(resp_omitted))

        resp_null = decode_response_line(
            b'{"status":"external_step","fault":null}\n', DEFAULT_MAX_LINE_BYTES
        )
        self.assertEqual(resp_null, ExternalStepResponse(fault=None))
        self.assertIsNone(expect_external_step(resp_null))

        for fault in ExternalFault:
            with self.subTest(fault=fault):
                line = json.dumps(
                    {"status": "external_step", "fault": fault.value}
                ).encode("utf-8") + b"\n"
                decoded = decode_response_line(line, DEFAULT_MAX_LINE_BYTES)
                self.assertEqual(decoded, ExternalStepResponse(fault=fault))
                self.assertIs(expect_external_step(decoded), fault)

        for bad_payload in (
            {"status": "external_step", "extra": 1},
            {"status": "external_step", "fault": "timeout", "extra": "x"},
            {"status": "external_step", "fault": "bogus"},
            {"status": "external_step", "fault": "TIMEOUT"},
            {"status": "external_step", "fault": 123},
            {"status": "external_step", "fault": True},
            {"status": "external_step", "fault": ["timeout"]},
            {"status": "external_step", "fault": {"kind": "timeout"}},
        ):
            with self.subTest(bad_payload=bad_payload):
                raw = (json.dumps(bad_payload) + "\n").encode("utf-8")
                with self.assertRaises(ControlRpcError):
                    decode_response_line(raw, DEFAULT_MAX_LINE_BYTES)

        with self.assertRaises(ValueError):
            ExternalStepResponse(fault="timeout")  # type: ignore[arg-type]

        with self.assertRaises(ControlRpcError) as err_ctx:
            expect_external_step(ErrorResponse(message="unknown worker"))
        self.assertEqual(err_ctx.exception.status_code, "error")
        self.assertIn("unknown worker", str(err_ctx.exception))

        with self.assertRaises(ControlRpcError) as mismatch_ctx:
            expect_external_step(OkResponse())
        self.assertEqual(mismatch_ctx.exception.status_code, "unexpected_status")

    def test_external_step_sync_and_async_clients_and_workers(self) -> None:
        responses: list[dict[str, Any]] = [
            {"status": "external_step"},
            {"status": "external_step", "fault": "timeout"},
            {"status": "external_step", "fault": "unavailable"},
            {"status": "external_step", "fault": "ambiguous_outcome"},
            {"status": "external_step", "fault": None},
            {"status": "error", "message": "worker not registered"},
        ]
        idx = 0

        def handler(req: dict[str, Any]) -> dict[str, Any]:
            nonlocal idx
            if req["op"] == "external_step":
                resp = responses[idx]
                idx += 1
                return resp
            return {"status": "ok"}

        with _MockRpcServer(handler) as server:
            with ControlRpcClient.from_addr(server.addr) as rpc:
                worker = Worker(7, rpc, proxy_addr="127.0.0.1:6432")
                self.assertIsNone(rpc.external_step(7, "step_0"))
                self.assertIs(
                    rpc.external_step(WorkerId(7), EffectLabel("step_1")),
                    ExternalFault.TIMEOUT,
                )
                self.assertIs(
                    worker.external_step("step_2"), ExternalFault.UNAVAILABLE
                )
                self.assertIs(
                    worker.external_step(EffectLabel("step_3")),
                    ExternalFault.AMBIGUOUS_OUTCOME,
                )
                self.assertIsNone(worker.external_step("step_4"))

                sent_before = len(server.requests)
                with self.assertRaises(ValueError):
                    rpc.external_step(7, "")
                with self.assertRaises(ValueError):
                    worker.external_step("bad\nlabel")
                self.assertEqual(len(server.requests), sent_before)

                with self.assertRaises(ControlRpcError) as err_ctx:
                    worker.external_step("step_5")
                self.assertEqual(err_ctx.exception.status_code, "error")
                self.assertIn("worker not registered", str(err_ctx.exception))

        self.assertEqual(
            server.requests,
            [
                {"op": "external_step", "worker": 7, "label": "step_0"},
                {"op": "external_step", "worker": 7, "label": "step_1"},
                {"op": "external_step", "worker": 7, "label": "step_2"},
                {"op": "external_step", "worker": 7, "label": "step_3"},
                {"op": "external_step", "worker": 7, "label": "step_4"},
                {"op": "external_step", "worker": 7, "label": "step_5"},
            ],
        )

        idx = 0
        async def _run_async() -> None:
            async with await AsyncControlRpcClient.from_addr(server.addr) as rpc:
                worker = AsyncWorker(9, rpc, proxy_addr="127.0.0.1:6432")
                self.assertIsNone(await rpc.external_step(9, "a_0"))
                self.assertIs(
                    await rpc.external_step(WorkerId(9), EffectLabel("a_1")),
                    ExternalFault.TIMEOUT,
                )
                self.assertIs(
                    await worker.external_step("a_2"), ExternalFault.UNAVAILABLE
                )
                self.assertIs(
                    await worker.external_step(EffectLabel("a_3")),
                    ExternalFault.AMBIGUOUS_OUTCOME,
                )
                self.assertIsNone(await worker.external_step("a_4"))

                sent_before = len(server.requests)
                with self.assertRaises(ValueError):
                    await rpc.external_step(9, "")
                with self.assertRaises(ValueError):
                    await worker.external_step("x" * (MAX_EFFECT_LABEL_BYTES + 1))
                self.assertEqual(len(server.requests), sent_before)

                with self.assertRaises(ControlRpcError) as err_ctx:
                    await worker.external_step("a_5")
                self.assertIn("worker not registered", str(err_ctx.exception))

        with _MockRpcServer(handler) as server:
            asyncio.run(_run_async())

        self.assertEqual(
            server.requests,
            [
                {"op": "external_step", "worker": 9, "label": "a_0"},
                {"op": "external_step", "worker": 9, "label": "a_1"},
                {"op": "external_step", "worker": 9, "label": "a_2"},
                {"op": "external_step", "worker": 9, "label": "a_3"},
                {"op": "external_step", "worker": 9, "label": "a_4"},
                {"op": "external_step", "worker": 9, "label": "a_5"},
            ],
        )

    def test_sidecar_and_wrappers_emit_and_validate_external_faults(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        ep = PostgresEndpoint.parse(upstream)
        specs = ("1:0:timeout", "w2:stripe:1:ambiguous_outcome")

        def _extract_repeated_flag(argv: Sequence[str], flag: str) -> list[str]:
            return [argv[i + 1] for i, tok in enumerate(argv) if tok == flag]

        default_cfg = SidecarConfig.create(upstream, binary="/usr/bin/pgsim")
        self.assertEqual(default_cfg.external_faults, ())
        self.assertNotIn("--external-fault", default_cfg.build_command())

        proxy_cfg = SidecarConfig.create(
            upstream, binary="/usr/bin/pgsim", external_faults=list(specs)
        )
        self.assertEqual(proxy_cfg.external_faults, specs)
        self.assertEqual(
            _extract_repeated_flag(proxy_cfg.build_command(), "--external-fault"),
            list(specs),
        )

        replay_cfg = SidecarConfig.create(
            upstream,
            binary="/usr/bin/pgsim",
            replay_trace="/tmp/in.trace",
            external_faults=specs,
        )
        self.assertEqual(replay_cfg.external_faults, specs)
        self.assertEqual(
            _extract_repeated_flag(replay_cfg.build_command(), "--external-fault"),
            list(specs),
        )

        # Direct SidecarConfig validation.
        with self.assertRaises(ValueError):
            SidecarConfig(
                upstream=ep,
                binary="/usr/bin/pgsim",
                external_faults=("-1:0:timeout",),
            )
        with self.assertRaises(ValueError):
            SidecarConfig(
                upstream=ep,
                binary="/usr/bin/pgsim",
                external_faults=("",),
            )
        with self.assertRaises(ValueError):
            SidecarConfig(
                upstream=ep,
                binary="/usr/bin/pgsim",
                external_faults="1:0:timeout",  # type: ignore[arg-type]
            )

        # Valid colon-in-label and unlabeled specs round-trip losslessly.
        from pgsim._runner_exec import _parse_external_fault_spec

        colon_spec = _parse_external_fault_spec("w1:stripe:charge:0:timeout")
        self.assertEqual(colon_spec.worker, WorkerId(1))
        self.assertEqual(colon_spec.label, EffectLabel("stripe:charge"))
        self.assertEqual(colon_spec.occurrence, 0)
        self.assertIs(colon_spec.fault, ExternalFault.TIMEOUT)
        self.assertEqual(colon_spec.to_cli_arg(), "w1:stripe:charge:0:timeout")

        unlabeled_spec = _parse_external_fault_spec("1:0:unavailable")
        self.assertEqual(unlabeled_spec.worker, WorkerId(1))
        self.assertIsNone(unlabeled_spec.label)
        self.assertEqual(unlabeled_spec.occurrence, 0)
        self.assertIs(unlabeled_spec.fault, ExternalFault.UNAVAILABLE)
        self.assertEqual(unlabeled_spec.to_cli_arg(), "1:0:unavailable")

        labeled_spec = _parse_external_fault_spec("w2:refund:3:ambiguous_outcome")
        self.assertEqual(labeled_spec.worker, WorkerId(2))
        self.assertEqual(labeled_spec.label, EffectLabel("refund"))
        self.assertEqual(labeled_spec.occurrence, 3)
        self.assertIs(labeled_spec.fault, ExternalFault.AMBIGUOUS_OUTCOME)
        self.assertEqual(labeled_spec.to_cli_arg(), "w2:refund:3:ambiguous_outcome")

        for valid_spec in (
            "w1:stripe:charge:0:timeout",
            "1:0:unavailable",
            "w2:refund:3:ambiguous_outcome",
        ):
            with self.subTest(valid_spec=valid_spec):
                cfg = SidecarConfig.create(
                    upstream, binary="/usr/bin/pgsim", external_faults=(valid_spec,)
                )
                self.assertEqual(
                    _extract_repeated_flag(cfg.build_command(), "--external-fault"),
                    [valid_spec],
                )

        malformed_specs = (
            "bogus",
            "1:0:unknown",
            "1:-1:timeout",
            "w1::0:timeout",
            "4294967296:0:timeout",
            "1:4294967296:timeout",
            "+1:0:timeout",
        )
        for bad_spec in malformed_specs:
            with self.subTest(bad_spec=bad_spec):
                with self.assertRaises(ValueError):
                    _parse_external_fault_spec(bad_spec)
                with self.assertRaises(ValueError):
                    SidecarConfig.create(
                        upstream, binary="/usr/bin/pgsim", external_faults=(bad_spec,)
                    )

        for bad_faults, exc_type in (
            ("1:0:timeout", TypeError),
            (b"1:0:timeout", TypeError),
            ([123], TypeError),
            ([""], ValueError),
            (["   \t"], ValueError),
            (["-1:0:timeout"], ValueError),
            (["--external-fault"], ValueError),
        ):
            with self.subTest(bad_faults=bad_faults):
                with self.assertRaises(exc_type):
                    SidecarConfig.create(
                        upstream,
                        binary="/usr/bin/pgsim",
                        external_faults=bad_faults,  # type: ignore[arg-type]
                    )

        sync_sc = ProxySidecar(
            upstream, binary="/usr/bin/pgsim", external_faults=specs
        )
        self.assertEqual(
            _extract_repeated_flag(
                sync_sc.config.build_command(), "--external-fault"
            ),
            list(specs),
        )

        replay_sc = ProxySidecar.replay(
            "/tmp/in.trace",
            upstream=upstream,
            binary="/usr/bin/pgsim",
            external_faults=specs,
        )
        self.assertEqual(
            _extract_repeated_flag(
                replay_sc.config.build_command(), "--external-fault"
            ),
            list(specs),
        )

        captured_configs: list[SidecarConfig] = []

        async def _fake_from_config(cls: Any, config: SidecarConfig) -> str:
            captured_configs.append(config)
            return "started"

        with patch.object(
            AsyncProxySidecar, "from_config", classmethod(_fake_from_config)
        ):
            asyncio.run(
                AsyncProxySidecar.start(
                    upstream, binary="/usr/bin/pgsim", external_faults=specs
                )
            )
            asyncio.run(
                AsyncProxySidecar.replay(
                    "/tmp/in.trace",
                    upstream=upstream,
                    binary="/usr/bin/pgsim",
                    external_faults=("0:0:unavailable",),
                )
            )
        self.assertEqual(captured_configs[0].external_faults, specs)
        self.assertEqual(captured_configs[1].external_faults, ("0:0:unavailable",))

        self.assertIn("external_faults", pytest_helpers.VerifyOptions.__annotations__)

        captured_kwargs: list[dict[str, Any]] = []

        class _FakeSidecar:
            def __init__(self, *args: Any, **kwargs: Any) -> None:
                captured_kwargs.append(kwargs)

            def __enter__(self) -> _FakeSidecar:
                return self

            def __exit__(self, *args: Any) -> None:
                return None

        with patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar):
            with pytest_helpers.pgsim_sidecar(upstream, external_faults=specs):
                pass
        self.assertEqual(captured_kwargs[-1]["external_faults"], specs)

        fake_pytest = types.ModuleType("pytest")

        def _fake_fixture(*, scope: str = "function") -> Callable[[Any], Any]:
            def _wrap(fn: Any) -> Any:
                return fn

            return _wrap

        fake_pytest.fixture = _fake_fixture  # type: ignore[attr-defined]
        with (
            patch.object(pytest_helpers, "ProxySidecar", _FakeSidecar),
            patch.object(
                pytest_helpers.importlib, "import_module", return_value=fake_pytest
            ),
        ):
            fixture_fn = pytest_helpers.make_sidecar_fixture(
                upstream, external_faults=("2:1:timeout",)
            )
            gen = fixture_fn()
            next(gen)
            with self.assertRaises(StopIteration):
                next(gen)
        self.assertEqual(captured_kwargs[-1]["external_faults"], ("2:1:timeout",))

    def test_all_runners_emit_and_validate_external_fault_flags(self) -> None:
        upstream = "postgres://postgres@127.0.0.1:5432/db"
        specs = ("1:0:timeout", "w2:stripe:1:ambiguous_outcome")
        envelopes: dict[str, dict[str, Any]] = {
            "explore": {
                "schema_version": 1,
                "command": "explore",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "choices": [],
                    "observed_site_count": 0,
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "sweep": {
                "schema_version": 1,
                "command": "sweep",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "faults_tested": 0,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "coverage_features": 0,
                },
            },
            "fuzz": {
                "schema_version": 1,
                "command": "fuzz",
                "outcome": "all_passed",
                "duration_ms": 1,
                "data": {
                    "runs_executed": 1,
                    "runs_attempted": 1,
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "shrink": {
                "schema_version": 1,
                "command": "shrink",
                "outcome": "reproduced",
                "duration_ms": 1,
                "data": {
                    "initial_size": 1,
                    "final_size": 1,
                    "evaluations": 1,
                    "workers": [],
                    "faults": [],
                    "preemptions": [],
                    "choices": [],
                },
            },
            "replay": {
                "schema_version": 1,
                "command": "replay",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "observed_site_count": 0,
                    "faults_fired": [],
                    "deadlocks": [],
                    "choices": [],
                    "coverage_features": 0,
                },
            },
            "verify": {
                "schema_version": 1,
                "command": "verify",
                "outcome": "passed",
                "duration_ms": 1,
                "data": {
                    "traces_replayed": 0,
                    "passed_count": 0,
                    "failed_count": 0,
                    "results": [],
                },
            },
        }

        calls: list[tuple[str, Callable[..., Any]]] = [
            ("explore", lambda **kw: explore(["app"], upstream=upstream, **kw)),
            ("sweep", lambda **kw: sweep(["app"], upstream=upstream, **kw)),
            ("fuzz", lambda **kw: fuzz(["app"], upstream=upstream, **kw)),
            (
                "shrink",
                lambda **kw: shrink("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "replay",
                lambda **kw: replay("/tmp/x.trace", ["app"], upstream=upstream, **kw),
            ),
            (
                "verify",
                lambda **kw: verify("/tmp/traces", ["app"], upstream=upstream, **kw),
            ),
        ]

        for name, invoke in calls:
            recorded: list[list[str]] = []

            def _fake_run(cmd: list[str], **_kwargs: Any) -> tuple[int, dict[str, Any], str]:
                recorded.append(list(cmd))
                return 0, envelopes[name], ""

            with self.subTest(runner=name):
                with patch("pgsim.runner._run_cli_json", side_effect=_fake_run):
                    res_none = invoke(binary="/usr/bin/pgsim")
                    self.assertTrue(res_none.ok)
                    self.assertNotIn("--external-fault", recorded[-1])

                    res_some = invoke(
                        binary="/usr/bin/pgsim",
                        external_faults=specs,
                    )
                    self.assertTrue(res_some.ok)
                    cmd = recorded[-1]
                    emitted = [
                        cmd[i + 1]
                        for i, tok in enumerate(cmd)
                        if tok == "--external-fault"
                    ]
                    self.assertEqual(emitted, list(specs))

                    before = len(recorded)
                    for bad_faults, exc_type in (
                        ("1:0:timeout", TypeError),
                        ([123], TypeError),
                        ([""], ValueError),
                        (["  "], ValueError),
                        (["-1:0:timeout"], ValueError),
                        (["bogus"], ValueError),
                        (["1:0:unknown"], ValueError),
                        (["1:-1:timeout"], ValueError),
                        (["w1::0:timeout"], ValueError),
                        (["4294967296:0:timeout"], ValueError),
                        (["1:4294967296:timeout"], ValueError),
                        (["+1:0:timeout"], ValueError),
                    ):
                        with self.assertRaises(exc_type):
                            invoke(
                                binary="/usr/bin/pgsim",
                                external_faults=bad_faults,
                            )
                    self.assertEqual(len(recorded), before)


if __name__ == "__main__":
    unittest.main()
