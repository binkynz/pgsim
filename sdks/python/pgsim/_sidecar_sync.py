"""Synchronous subprocess lifecycle manager for ``pgsim proxy`` and ``pgsim replay``."""

from __future__ import annotations

import os
import queue
import subprocess
import threading
import time
from collections.abc import Sequence
from types import TracebackType
from typing import IO

from ._protocol import (
    CompletedEvent,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS,
    ErrorEvent,
    MAX_STDERR_TAIL_BYTES,
    ReadyEvent,
    SidecarEvent,
    parse_sidecar_event_line,
)
from ._runner_exec import (
    _register_process_group,
    _terminate_process_group,
    _wait_leader_without_reap_sync,
)
from ._sidecar_common import (
    SidecarConfig,
    _BaseProxySidecar,
    _READ_CHUNK_BYTES,
    _SidecarClosed,
    _SidecarClosing,
    _SidecarCreated,
    _SidecarRunning,
    _SyncSidecarState,
    _TailBuffer,
    _close_rpc_timeout,
    _error_from_event,
    _format_runtime_error,
    _format_startup_error,
    _format_stderr_detail,
)
from .errors import (
    ControlRpcError,
    ProtocolMismatchError,
    SidecarError,
    SidecarProtocolError,
    SidecarStartupError,
    SidecarStateError,
)
from .rpc import ControlRpcClient
from .types import (
    AttributionModeInput,
    DivergenceModeInput,
    FaultPolicyInput,
    HostPort,
    ListenAddress,
    PostgresEndpoint,
    UpstreamTlsModeInput,
    WorkerId,
)
from .worker import Worker

__all__ = ["ProxySidecar"]


def _reap_sync_process(
    proc: subprocess.Popen[bytes],
    *,
    graceful: bool,
    shutdown_deadline: float,
) -> None:
    if graceful and proc.poll() is None:
        remaining_grace = max(0.0, shutdown_deadline - time.monotonic())
        if remaining_grace > 0:
            _wait_leader_without_reap_sync(proc, remaining_grace)
    _terminate_process_group(proc)


def _join_sync_threads(stdout_thread: threading.Thread, stderr_thread: threading.Thread) -> None:
    stdio_deadline = time.monotonic() + DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS
    stdout_thread.join(timeout=max(0.0, stdio_deadline - time.monotonic()))
    stderr_thread.join(timeout=max(0.0, stdio_deadline - time.monotonic()))


class ProxySidecar(_BaseProxySidecar):
    """Spawns and manages a ``pgsim proxy`` or ``pgsim replay`` subprocess."""

    def __init__(
        self,
        upstream: PostgresEndpoint | str,
        *,
        binary: str | None = None,
        listen: ListenAddress | HostPort | str = "127.0.0.1:0",
        rpc_listen: ListenAddress | HostPort | str = "127.0.0.1:0",
        seed: int | None = None,
        max_preemptions: int | None = None,
        yield_budget: int | None = None,
        faults: Sequence[str] = (),
        fault_policy: FaultPolicyInput | None = None,
        attribution: AttributionModeInput | None = None,
        clock_initial_us: int | None = None,
        clock_step_us: int | None = None,
        upstream_tls: UpstreamTlsModeInput | None = None,
        upstream_ca_cert: str | os.PathLike[str] | None = None,
        client_tls_cert: str | os.PathLike[str] | None = None,
        client_tls_key: str | os.PathLike[str] | None = None,
        external_faults: Sequence[str] = (),
        setup_sql: str | None = None,
        reset_sql: str | None = None,
        trace_out: str | os.PathLike[str] | None = None,
        replay_trace: str | os.PathLike[str] | None = None,
        divergence: DivergenceModeInput | None = None,
        extra_args: Sequence[str] = (),
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> None:
        config = SidecarConfig.create(
            upstream,
            binary=binary,
            listen=listen,
            rpc_listen=rpc_listen,
            seed=seed,
            max_preemptions=max_preemptions,
            yield_budget=yield_budget,
            faults=faults,
            fault_policy=fault_policy,
            attribution=attribution,
            clock_initial_us=clock_initial_us,
            clock_step_us=clock_step_us,
            upstream_tls=upstream_tls,
            upstream_ca_cert=upstream_ca_cert,
            client_tls_cert=client_tls_cert,
            client_tls_key=client_tls_key,
            external_faults=external_faults,
            setup_sql=setup_sql,
            reset_sql=reset_sql,
            trace_out=trace_out,
            replay_trace=replay_trace,
            divergence=divergence,
            extra_args=extra_args,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )
        self._init_state(config)

    def _init_state(self, config: SidecarConfig) -> None:
        self._config = config
        self._state_lock = threading.Lock()
        self._state: _SyncSidecarState = _SidecarCreated()
        self._active_rpc: ControlRpcClient | None = None
        self._completed_event: CompletedEvent | None = None
        self._last_error: SidecarError | None = None
        self._ready_queue: queue.Queue[ReadyEvent | BaseException] = queue.Queue()
        self._stderr_lock = threading.Lock()
        self._stderr_tail = _TailBuffer(MAX_STDERR_TAIL_BYTES)

    @classmethod
    def from_config(cls, config: SidecarConfig) -> ProxySidecar:
        """Create a sidecar from a pre-validated :class:`SidecarConfig`."""
        instance = cls.__new__(cls)
        instance._init_state(config)
        return instance

    @classmethod
    def replay(
        cls,
        trace_path: str | os.PathLike[str],
        *,
        upstream: PostgresEndpoint | str,
        binary: str | None = None,
        listen: ListenAddress | HostPort | str = "127.0.0.1:0",
        rpc_listen: ListenAddress | HostPort | str = "127.0.0.1:0",
        fault_policy: FaultPolicyInput | None = None,
        attribution: AttributionModeInput | None = None,
        clock_initial_us: int | None = None,
        clock_step_us: int | None = None,
        upstream_tls: UpstreamTlsModeInput | None = None,
        upstream_ca_cert: str | os.PathLike[str] | None = None,
        client_tls_cert: str | os.PathLike[str] | None = None,
        client_tls_key: str | os.PathLike[str] | None = None,
        external_faults: Sequence[str] = (),
        setup_sql: str | None = None,
        reset_sql: str | None = None,
        divergence: DivergenceModeInput | None = None,
        trace_out: str | os.PathLike[str] | None = None,
        extra_args: Sequence[str] = (),
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> ProxySidecar:
        """Create a sidecar configured to run ``pgsim replay <trace_path>``."""
        return cls(
            upstream,
            binary=binary,
            listen=listen,
            rpc_listen=rpc_listen,
            fault_policy=fault_policy,
            attribution=attribution,
            clock_initial_us=clock_initial_us,
            clock_step_us=clock_step_us,
            upstream_tls=upstream_tls,
            upstream_ca_cert=upstream_ca_cert,
            client_tls_cert=client_tls_cert,
            client_tls_key=client_tls_key,
            external_faults=external_faults,
            setup_sql=setup_sql,
            reset_sql=reset_sql,
            trace_out=trace_out,
            replay_trace=trace_path,
            divergence=divergence,
            extra_args=extra_args,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )

    def __enter__(self) -> ProxySidecar:
        self.start()
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    @property
    def config(self) -> SidecarConfig:
        """Immutable :class:`SidecarConfig` used to launch this sidecar."""
        return self._config

    def _require_running(self) -> _SidecarRunning:
        with self._state_lock:
            state = self._state
        if isinstance(state, _SidecarRunning):
            return state
        if isinstance(state, (_SidecarClosing, _SidecarClosed)):
            raise SidecarStateError("ProxySidecar has been closed")
        raise SidecarStateError("ProxySidecar has not been started")

    @property
    def ready_event(self) -> ReadyEvent:
        """Parsed ``ready`` NDJSON event emitted by the sidecar on startup."""
        return self._require_running().ready_event

    @property
    def rpc(self) -> ControlRpcClient:
        """Connected Control RPC client talking to this sidecar."""
        return self._require_running().rpc

    @property
    def completed_event(self) -> CompletedEvent | None:
        """Parsed ``completed`` NDJSON event emitted by the proxy on shutdown, if received."""
        return self._completed_event

    @property
    def last_error(self) -> SidecarError | None:
        """Last ``error`` or post-ready protocol error emitted by the sidecar, if any."""
        return self._last_error

    def _stderr_text(self) -> str:
        with self._stderr_lock:
            return self._stderr_tail.text()

    def _drain_stderr(self, pipe: IO[bytes]) -> None:
        try:
            while True:
                chunk = pipe.read(_READ_CHUNK_BYTES)
                if not chunk:
                    break
                with self._stderr_lock:
                    self._stderr_tail.append(chunk)
        except OSError:
            pass
        finally:
            try:
                pipe.close()
            except OSError:
                pass

    def _record_post_ready_error_and_abort(self, err: SidecarError) -> None:
        with self._state_lock:
            if self._last_error is None:
                self._last_error = err
            active_rpc = self._active_rpc
        if active_rpc is not None:
            active_rpc._abort()

    def _drain_stdout(self, pipe: IO[bytes]) -> None:
        ready_sent = False
        too_long = False
        max_line_bytes = DEFAULT_MAX_LINE_BYTES
        read_limit = max_line_bytes + 2
        try:
            while True:
                raw = pipe.readline(read_limit)
                if not raw:
                    break
                if too_long:
                    if raw.endswith(b"\n"):
                        too_long = False
                    continue
                if len(raw) == read_limit and not raw.endswith(b"\n"):
                    too_long = True
                    exc = SidecarProtocolError(
                        f"pgsim proxy stdout line exceeded {max_line_bytes} bytes"
                    )
                    if not ready_sent:
                        self._ready_queue.put(exc)
                        ready_sent = True
                    else:
                        self._record_post_ready_error_and_abort(exc)
                    continue
                try:
                    event: SidecarEvent | None = parse_sidecar_event_line(
                        raw, max_line_bytes
                    )
                except (ProtocolMismatchError, SidecarProtocolError) as exc:
                    if not ready_sent:
                        self._ready_queue.put(exc)
                        ready_sent = True
                    elif isinstance(exc, SidecarProtocolError):
                        self._record_post_ready_error_and_abort(exc)
                    continue

                if event is None:
                    continue
                if isinstance(event, ReadyEvent):
                    if not ready_sent:
                        self._ready_queue.put(event)
                        ready_sent = True
                elif isinstance(event, CompletedEvent):
                    self._completed_event = event
                elif isinstance(event, ErrorEvent):
                    err = _error_from_event(event)
                    if not ready_sent:
                        with self._state_lock:
                            if self._last_error is None:
                                self._last_error = err
                        self._ready_queue.put(err)
                        ready_sent = True
                    else:
                        self._record_post_ready_error_and_abort(err)
        except OSError:
            pass
        finally:
            if not ready_sent:
                self._ready_queue.put(
                    SidecarStartupError("pgsim proxy exited before emitting ready event")
                )
            try:
                pipe.close()
            except OSError:
                pass

    def _abort_startup(
        self,
        proc: subprocess.Popen[bytes],
        stdout_thread: threading.Thread,
        stderr_thread: threading.Thread,
    ) -> str:
        _reap_sync_process(
            proc,
            graceful=False,
            shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
        )
        _join_sync_threads(stdout_thread, stderr_thread)
        return self._stderr_text()

    def start(self) -> ProxySidecar:
        """Spawn the sidecar subprocess, verify its ``ready`` event, and connect Control RPC."""
        with self._state_lock:
            if isinstance(self._state, _SidecarRunning):
                raise SidecarStateError("ProxySidecar has already been started")
            if isinstance(self._state, (_SidecarClosing, _SidecarClosed)):
                raise SidecarStateError("ProxySidecar has been closed and cannot be restarted")

        cmd = self._config.build_command()
        try:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                bufsize=0,
                start_new_session=(os.name == "posix"),
            )
            _register_process_group(proc.pid)
        except OSError as exc:
            with self._state_lock:
                self._state = _SidecarClosed(completed_event=None)
            raise SidecarStartupError(f"failed to spawn pgsim proxy: {exc}") from exc

        stdout_pipe = proc.stdout
        stderr_pipe = proc.stderr
        if stdout_pipe is None or stderr_pipe is None:
            _reap_sync_process(
                proc,
                graceful=False,
                shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
            )
            with self._state_lock:
                self._state = _SidecarClosed(completed_event=None)
            raise SidecarStartupError("pgsim proxy subprocess did not expose stdout/stderr pipes")

        stdout_thread = threading.Thread(
            target=self._drain_stdout,
            args=(stdout_pipe,),
            name="pgsim-sidecar-stdout",
            daemon=True,
        )
        stderr_thread = threading.Thread(
            target=self._drain_stderr,
            args=(stderr_pipe,),
            name="pgsim-sidecar-stderr",
            daemon=True,
        )
        stdout_thread.start()
        stderr_thread.start()

        deadline = time.monotonic() + self._config.startup_timeout
        try:
            remaining = max(0.0, deadline - time.monotonic())
            item = self._ready_queue.get(timeout=remaining)
            if isinstance(item, BaseException):
                stderr = self._abort_startup(proc, stdout_thread, stderr_thread)
                if isinstance(item, ProtocolMismatchError):
                    with self._state_lock:
                        self._state = _SidecarClosed(completed_event=self._completed_event)
                    raise item
                formatted = _format_startup_error(item, stderr)
                with self._state_lock:
                    self._last_error = formatted
                    self._state = _SidecarClosed(
                        completed_event=self._completed_event,
                        error=formatted,
                    )
                raise formatted from item

            ready = item
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"timed out after {self._config.startup_timeout:.1f}s "
                    "connecting to pgsim Control RPC"
                )
            rpc = ControlRpcClient.from_addr(ready.rpc_endpoint, connect_timeout=remaining)
            with self._state_lock:
                self._active_rpc = rpc
                post_ready_err = self._last_error
            if post_ready_err is not None and self._completed_event is None:
                rpc.close()
                stderr = self._abort_startup(proc, stdout_thread, stderr_thread)
                final_err = _format_runtime_error(post_ready_err, stderr)
                with self._state_lock:
                    self._active_rpc = None
                    self._last_error = final_err
                    self._state = _SidecarClosed(
                        completed_event=self._completed_event,
                        error=final_err,
                    )
                raise final_err
            with self._state_lock:
                self._state = _SidecarRunning(
                    proc=proc,
                    ready_event=ready,
                    rpc=rpc,
                    stdout_thread=stdout_thread,
                    stderr_thread=stderr_thread,
                )
            return self
        except queue.Empty as exc:
            stderr = self._abort_startup(proc, stdout_thread, stderr_thread)
            with self._state_lock:
                self._state = _SidecarClosed(completed_event=self._completed_event)
            detail = _format_stderr_detail(stderr)
            raise TimeoutError(
                f"timed out after {self._config.startup_timeout:.1f}s "
                f"waiting for pgsim proxy ready event{detail}"
            ) from exc
        except BaseException:
            with self._state_lock:
                already_closed = isinstance(self._state, _SidecarClosed)
            if not already_closed:
                self._abort_startup(proc, stdout_thread, stderr_thread)
                with self._state_lock:
                    self._active_rpc = None
                    self._state = _SidecarClosed(completed_event=self._completed_event)
            raise

    def worker(self, worker_id: WorkerId | int) -> Worker:
        """Register ``worker_id`` with the broker and return a bound :class:`Worker`."""
        running = self._require_running()
        worker = Worker(
            worker_id,
            running.rpc,
            proxy_endpoint=running.ready_event.proxy_endpoint,
            proxy_url=self._config.upstream,
        )
        worker.register()
        return worker

    def close(self) -> CompletedEvent | None:
        """Gracefully shut down RPC and reap the proxy subprocess (no zombies)."""
        wait_event: threading.Event | None = None
        running: _SidecarRunning | None = None
        done_event: threading.Event | None = None

        with self._state_lock:
            state = self._state
            if isinstance(state, _SidecarClosed):
                if state.error is not None and state.completed_event is None:
                    raise state.error
                return state.completed_event
            if isinstance(state, _SidecarCreated):
                self._state = _SidecarClosed(completed_event=None)
                return None
            if isinstance(state, _SidecarClosing):
                wait_event = state.done
            else:
                done_event = threading.Event()
                self._state = _SidecarClosing(done=done_event)
                running = state

        if wait_event is not None:
            wait_event.wait()
            with self._state_lock:
                closed = self._state
            if isinstance(closed, _SidecarClosed):
                if closed.error is not None and closed.completed_event is None:
                    raise closed.error
                return closed.completed_event
            return self._completed_event

        assert running is not None and done_event is not None
        final_error: SidecarError | None = None
        completed: CompletedEvent | None = None
        try:
            graceful = False
            shutdown_deadline = time.monotonic() + self._config.shutdown_timeout
            try:
                rpc_timeout = _close_rpc_timeout(
                    shutdown_deadline, self._config.shutdown_timeout
                )
                running.rpc.shutdown(timeout=rpc_timeout)
                graceful = True
            except (ControlRpcError, OSError):
                pass
            finally:
                running.rpc.close()

            _reap_sync_process(
                running.proc,
                graceful=graceful,
                shutdown_deadline=shutdown_deadline,
            )
            _join_sync_threads(running.stdout_thread, running.stderr_thread)
            completed = self._completed_event
            with self._state_lock:
                raw_err = self._last_error
            if raw_err is not None and completed is None:
                final_error = _format_runtime_error(raw_err, self._stderr_text())
        finally:
            with self._state_lock:
                self._active_rpc = None
                if final_error is not None:
                    self._last_error = final_error
                self._state = _SidecarClosed(completed_event=completed, error=final_error)
            done_event.set()

        if final_error is not None and completed is None:
            raise final_error
        return completed
