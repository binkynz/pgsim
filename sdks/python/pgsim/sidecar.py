"""Lifecycle managers for ``pgsim proxy`` and ``pgsim replay`` sidecar subprocesses."""

from __future__ import annotations

import asyncio
import os
import queue
import subprocess
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from types import TracebackType
from typing import IO, TypeAlias

from ._protocol import (
    CompletedEvent,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_MIN_CLOSE_RPC_TIMEOUT_SECONDS,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS,
    DEFAULT_TERMINATE_GRACE_SECONDS,
    DivergenceMode,
    ErrorEvent,
    FaultPolicy,
    MAX_STDERR_TAIL_BYTES,
    ReadyEvent,
    SidecarConfig,
    SidecarEvent,
    _TailBuffer,
    parse_sidecar_event_line,
)
from .errors import (
    ControlRpcError,
    ProtocolMismatchError,
    SidecarError,
    SidecarProtocolError,
    SidecarStartupError,
    SidecarStateError,
)
from .rpc import AsyncControlRpcClient, ControlRpcClient
from .types import HostPort, PostgresEndpoint, WorkerId
from .worker import AsyncWorker, Worker

__all__ = [
    "AsyncProxySidecar",
    "CompletedEvent",
    "DEFAULT_SHUTDOWN_TIMEOUT_SECONDS",
    "DEFAULT_STARTUP_TIMEOUT_SECONDS",
    "ErrorEvent",
    "MAX_STDERR_TAIL_BYTES",
    "ProxySidecar",
    "ReadyEvent",
    "SidecarConfig",
]

_READ_CHUNK_BYTES = 4096


@dataclass(frozen=True, slots=True)
class _SidecarCreated:
    pass


@dataclass(slots=True)
class _SidecarRunning:
    proc: subprocess.Popen[bytes]
    ready_event: ReadyEvent
    rpc: ControlRpcClient
    stdout_thread: threading.Thread
    stderr_thread: threading.Thread


@dataclass(slots=True)
class _AsyncSidecarRunning:
    proc: asyncio.subprocess.Process
    ready_event: ReadyEvent
    rpc: AsyncControlRpcClient
    stdout_task: asyncio.Task[None]
    stderr_task: asyncio.Task[None]


@dataclass(frozen=True, slots=True)
class _SidecarClosing:
    done: threading.Event


@dataclass(frozen=True, slots=True)
class _AsyncSidecarClosing:
    task: asyncio.Task[CompletedEvent | None]


@dataclass(frozen=True, slots=True)
class _SidecarClosed:
    completed_event: CompletedEvent | None
    error: SidecarError | None = None


_SyncSidecarState: TypeAlias = (
    _SidecarCreated | _SidecarRunning | _SidecarClosing | _SidecarClosed
)
_AsyncSidecarState: TypeAlias = (
    _AsyncSidecarRunning | _AsyncSidecarClosing | _SidecarClosed
)


def _format_stderr_detail(stderr: str) -> str:
    return f": {stderr}" if stderr else ""


def _close_rpc_timeout(deadline: float, shutdown_timeout: float) -> float:
    floor = min(DEFAULT_MIN_CLOSE_RPC_TIMEOUT_SECONDS, shutdown_timeout)
    return max(floor, deadline - time.monotonic())


def _error_from_event(event: ErrorEvent, *, stderr: str = "") -> SidecarStartupError:
    prefix = f"pgsim proxy error ({event.code})" if event.code else "pgsim proxy error"
    detail = _format_stderr_detail(stderr)
    return SidecarStartupError(f"{prefix}: {event.message}{detail}", stderr=stderr)


def _format_startup_error(item: BaseException, stderr: str) -> SidecarError:
    detail = _format_stderr_detail(stderr)
    if isinstance(item, SidecarProtocolError):
        return SidecarProtocolError(f"{item.message}{detail}", stderr=stderr)
    if isinstance(item, SidecarStartupError):
        return SidecarStartupError(f"{item.message}{detail}", stderr=stderr)
    return SidecarStartupError(f"pgsim proxy failed to start: {item}{detail}", stderr=stderr)


def _format_runtime_error(err: SidecarError, stderr: str) -> SidecarError:
    if not stderr or err.stderr:
        return err
    detail = _format_stderr_detail(stderr)
    if isinstance(err, SidecarProtocolError):
        return SidecarProtocolError(f"{err.message}{detail}", stderr=stderr)
    if isinstance(err, SidecarStartupError):
        return SidecarStartupError(f"{err.message}{detail}", stderr=stderr)
    return SidecarError(f"{err.message}{detail}", stderr=stderr)


def _reap_sync_process(
    proc: subprocess.Popen[bytes],
    *,
    graceful: bool,
    shutdown_deadline: float,
) -> None:
    def _wait(timeout: float) -> bool:
        try:
            proc.wait(timeout=timeout)
            return True
        except subprocess.TimeoutExpired:
            return False

    if proc.poll() is not None:
        return

    remaining_grace = max(0.0, shutdown_deadline - time.monotonic())
    exited = _wait(remaining_grace) if graceful and remaining_grace > 0 else False
    if not exited:
        try:
            proc.terminate()
        except ProcessLookupError:
            pass
        exited = _wait(DEFAULT_TERMINATE_GRACE_SECONDS)
    if not exited:
        try:
            proc.kill()
        except ProcessLookupError:
            pass
        proc.wait()


def _join_sync_threads(stdout_thread: threading.Thread, stderr_thread: threading.Thread) -> None:
    stdio_deadline = time.monotonic() + DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS
    stdout_thread.join(timeout=max(0.0, stdio_deadline - time.monotonic()))
    stderr_thread.join(timeout=max(0.0, stdio_deadline - time.monotonic()))


class ProxySidecar:
    """Spawns and manages a ``pgsim proxy`` or ``pgsim replay`` subprocess."""

    def __init__(
        self,
        upstream: PostgresEndpoint | str,
        *,
        binary: str | None = None,
        listen: str = "127.0.0.1:0",
        rpc_listen: str = "127.0.0.1:0",
        seed: int | None = None,
        max_preemptions: int | None = None,
        yield_budget: int | None = None,
        faults: Sequence[str] = (),
        fault_policy: FaultPolicy | None = None,
        reset_sql: str | None = None,
        trace_out: str | os.PathLike[str] | None = None,
        replay_trace: str | os.PathLike[str] | None = None,
        divergence: DivergenceMode | None = None,
        extra_args: Sequence[str] = (),
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> None:
        self._config = SidecarConfig.create(
            upstream,
            binary=binary,
            listen=listen,
            rpc_listen=rpc_listen,
            seed=seed,
            max_preemptions=max_preemptions,
            yield_budget=yield_budget,
            faults=faults,
            fault_policy=fault_policy,
            reset_sql=reset_sql,
            trace_out=trace_out,
            replay_trace=replay_trace,
            divergence=divergence,
            extra_args=extra_args,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )
        self._init_state(self._config)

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
        listen: str = "127.0.0.1:0",
        rpc_listen: str = "127.0.0.1:0",
        fault_policy: FaultPolicy | None = None,
        reset_sql: str | None = None,
        divergence: DivergenceMode | None = None,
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
    def proxy_endpoint(self) -> HostPort:
        """Bound TCP endpoint of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint

    @property
    def proxy_listen(self) -> str:
        """Bound ``host:port`` address of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_listen

    @property
    def proxy_host(self) -> str:
        """Bound host of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint.host

    @property
    def proxy_port(self) -> int:
        """Bound port of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint.port

    @property
    def rpc_endpoint(self) -> HostPort:
        """Bound TCP endpoint of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint

    @property
    def rpc_listen(self) -> str:
        """Bound ``host:port`` address of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_listen

    @property
    def rpc_host(self) -> str:
        """Bound host of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint.host

    @property
    def rpc_port(self) -> int:
        """Bound port of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint.port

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

    def _drain_stdout(self, pipe: IO[bytes]) -> None:
        ready_sent = False
        try:
            while True:
                raw = pipe.readline(DEFAULT_MAX_LINE_BYTES + 2)
                if not raw:
                    break
                try:
                    event: SidecarEvent | None = parse_sidecar_event_line(
                        raw, DEFAULT_MAX_LINE_BYTES
                    )
                except (ProtocolMismatchError, SidecarProtocolError) as exc:
                    if not ready_sent:
                        self._ready_queue.put(exc)
                        ready_sent = True
                    elif isinstance(exc, SidecarProtocolError):
                        with self._state_lock:
                            if self._last_error is None:
                                self._last_error = exc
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
                    with self._state_lock:
                        if self._last_error is None:
                            self._last_error = err
                        active_rpc = self._active_rpc
                    if not ready_sent:
                        self._ready_queue.put(err)
                        ready_sent = True
                    elif active_rpc is not None:
                        active_rpc._abort()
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
            )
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
                _reap_sync_process(
                    proc,
                    graceful=False,
                    shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
                )
                _join_sync_threads(stdout_thread, stderr_thread)
                stderr = self._stderr_text()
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
                _reap_sync_process(
                    proc,
                    graceful=False,
                    shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
                )
                _join_sync_threads(stdout_thread, stderr_thread)
                final_err = _format_runtime_error(post_ready_err, self._stderr_text())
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
            _reap_sync_process(
                proc,
                graceful=False,
                shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
            )
            _join_sync_threads(stdout_thread, stderr_thread)
            with self._state_lock:
                self._state = _SidecarClosed(completed_event=self._completed_event)
            stderr = self._stderr_text()
            detail = _format_stderr_detail(stderr)
            raise TimeoutError(
                f"timed out after {self._config.startup_timeout:.1f}s "
                f"waiting for pgsim proxy ready event{detail}"
            ) from exc
        except BaseException:
            with self._state_lock:
                already_closed = isinstance(self._state, _SidecarClosed)
            if not already_closed:
                _reap_sync_process(
                    proc,
                    graceful=False,
                    shutdown_deadline=time.monotonic() + self._config.shutdown_timeout,
                )
                _join_sync_threads(stdout_thread, stderr_thread)
                with self._state_lock:
                    self._active_rpc = None
                    self._state = _SidecarClosed(completed_event=self._completed_event)
            raise

    def connection_url(self, base_url: PostgresEndpoint | str, app_name: str) -> str:
        """Rewrite ``base_url`` to route through this sidecar with ``app_name``."""
        return (
            PostgresEndpoint.coerce(base_url)
            .with_target(self.proxy_endpoint, app_name)
            .to_url()
        )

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


class AsyncProxySidecar:
    """Asynchronous ``asyncio`` lifecycle manager for ``pgsim proxy`` / ``pgsim replay``."""

    def __init__(
        self,
        proc: asyncio.subprocess.Process,
        ready_event: ReadyEvent,
        rpc: AsyncControlRpcClient,
        *,
        stdout_task: asyncio.Task[None],
        stderr_task: asyncio.Task[None],
        completed_ref: list[CompletedEvent | None],
        error_ref: list[SidecarError | None],
        stderr_tail: _TailBuffer,
        shutdown_timeout: float,
        upstream: PostgresEndpoint | str | None = None,
    ) -> None:
        self._state: _AsyncSidecarState = _AsyncSidecarRunning(
            proc=proc,
            ready_event=ready_event,
            rpc=rpc,
            stdout_task=stdout_task,
            stderr_task=stderr_task,
        )
        self._completed_ref = completed_ref
        self._error_ref = error_ref
        self._stderr_tail = stderr_tail
        self._shutdown_timeout = shutdown_timeout
        self._upstream = (
            PostgresEndpoint.coerce(upstream) if upstream is not None else None
        )

    @classmethod
    async def from_config(cls, config: SidecarConfig) -> AsyncProxySidecar:
        """Spawn a sidecar asynchronously from a validated :class:`SidecarConfig`."""
        cmd = config.build_command()
        try:
            proc = await asyncio.create_subprocess_exec(
                *cmd,
                stdin=asyncio.subprocess.DEVNULL,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=DEFAULT_MAX_LINE_BYTES + 2,
            )
        except OSError as exc:
            raise SidecarStartupError(f"failed to spawn pgsim proxy: {exc}") from exc

        stdout_pipe = proc.stdout
        stderr_pipe = proc.stderr
        if stdout_pipe is None or stderr_pipe is None:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
            raise SidecarStartupError("pgsim proxy subprocess did not expose stdout/stderr pipes")

        loop = asyncio.get_running_loop()
        ready_future: asyncio.Future[ReadyEvent] = loop.create_future()
        completed_ref: list[CompletedEvent | None] = [None]
        error_ref: list[SidecarError | None] = [None]
        rpc_ref: list[AsyncControlRpcClient | None] = [None]
        stderr_tail = _TailBuffer(MAX_STDERR_TAIL_BYTES)

        async def _drain_stderr() -> None:
            try:
                while True:
                    chunk = await stderr_pipe.read(_READ_CHUNK_BYTES)
                    if not chunk:
                        break
                    stderr_tail.append(chunk)
            except OSError:
                pass

        async def _drain_stdout() -> None:
            try:
                while True:
                    try:
                        raw = await stdout_pipe.readline()
                    except (ValueError, asyncio.LimitOverrunError) as exc:
                        err = SidecarProtocolError(
                            f"pgsim proxy stdout line exceeded maximum size: {exc}"
                        )
                        if not ready_future.done():
                            ready_future.set_exception(err)
                        elif error_ref[0] is None:
                            error_ref[0] = err
                        continue
                    if not raw:
                        break
                    try:
                        event: SidecarEvent | None = parse_sidecar_event_line(
                            raw, DEFAULT_MAX_LINE_BYTES
                        )
                    except (ProtocolMismatchError, SidecarProtocolError) as exc:
                        if not ready_future.done():
                            ready_future.set_exception(exc)
                        elif isinstance(exc, SidecarProtocolError) and error_ref[0] is None:
                            error_ref[0] = exc
                        continue

                    if event is None:
                        continue
                    if isinstance(event, ReadyEvent):
                        if not ready_future.done():
                            ready_future.set_result(event)
                    elif isinstance(event, CompletedEvent):
                        completed_ref[0] = event
                    elif isinstance(event, ErrorEvent):
                        err = _error_from_event(event)
                        if error_ref[0] is None:
                            error_ref[0] = err
                        if not ready_future.done():
                            ready_future.set_exception(err)
                        elif rpc_ref[0] is not None:
                            rpc_ref[0]._abort()
            except OSError:
                pass
            finally:
                if not ready_future.done():
                    ready_future.set_exception(
                        SidecarStartupError("pgsim proxy exited before emitting ready event")
                    )

        stdout_task = asyncio.create_task(_drain_stdout(), name="pgsim-async-sidecar-stdout")
        stderr_task = asyncio.create_task(_drain_stderr(), name="pgsim-async-sidecar-stderr")

        async def _cleanup() -> str:
            if proc.returncode is None:
                proc.kill()
            await proc.wait()
            await asyncio.gather(stdout_task, stderr_task, return_exceptions=True)
            return stderr_tail.text()

        deadline = time.monotonic() + config.startup_timeout
        try:
            ready = await asyncio.wait_for(ready_future, timeout=config.startup_timeout)
            remaining = max(0.0, deadline - time.monotonic())
            if remaining <= 0:
                raise TimeoutError(
                    f"timed out after {config.startup_timeout:.1f}s "
                    "connecting to pgsim Control RPC"
                )
            rpc = await AsyncControlRpcClient.from_addr(
                ready.rpc_endpoint,
                connect_timeout=remaining,
            )
            rpc_ref[0] = rpc
            if error_ref[0] is not None and completed_ref[0] is None:
                await rpc.close()
                stderr = await _cleanup()
                raise _format_runtime_error(error_ref[0], stderr)
            return cls(
                proc,
                ready,
                rpc,
                stdout_task=stdout_task,
                stderr_task=stderr_task,
                completed_ref=completed_ref,
                error_ref=error_ref,
                stderr_tail=stderr_tail,
                shutdown_timeout=config.shutdown_timeout,
                upstream=config.upstream,
            )
        except TimeoutError as exc:
            stderr = await _cleanup()
            detail = _format_stderr_detail(stderr)
            raise TimeoutError(
                f"timed out after {config.startup_timeout:.1f}s "
                f"waiting for pgsim proxy ready event{detail}"
            ) from exc
        except ProtocolMismatchError:
            await _cleanup()
            raise
        except BaseException as exc:
            stderr = await _cleanup()
            if isinstance(exc, (SidecarProtocolError, SidecarStartupError)):
                formatted = _format_startup_error(exc, stderr)
                raise formatted from exc
            if isinstance(exc, Exception):
                raise _format_startup_error(exc, stderr) from exc
            raise

    @classmethod
    async def start(
        cls,
        upstream: PostgresEndpoint | str,
        *,
        binary: str | None = None,
        listen: str = "127.0.0.1:0",
        rpc_listen: str = "127.0.0.1:0",
        seed: int | None = None,
        max_preemptions: int | None = None,
        yield_budget: int | None = None,
        faults: Sequence[str] = (),
        fault_policy: FaultPolicy | None = None,
        reset_sql: str | None = None,
        trace_out: str | os.PathLike[str] | None = None,
        replay_trace: str | os.PathLike[str] | None = None,
        divergence: DivergenceMode | None = None,
        extra_args: Sequence[str] = (),
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> AsyncProxySidecar:
        """Spawn the sidecar asynchronously, verify ``ready``, and connect async Control RPC."""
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
            reset_sql=reset_sql,
            trace_out=trace_out,
            replay_trace=replay_trace,
            divergence=divergence,
            extra_args=extra_args,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )
        return await cls.from_config(config)

    @classmethod
    async def replay(
        cls,
        trace_path: str | os.PathLike[str],
        *,
        upstream: PostgresEndpoint | str,
        binary: str | None = None,
        listen: str = "127.0.0.1:0",
        rpc_listen: str = "127.0.0.1:0",
        fault_policy: FaultPolicy | None = None,
        reset_sql: str | None = None,
        divergence: DivergenceMode | None = None,
        trace_out: str | os.PathLike[str] | None = None,
        extra_args: Sequence[str] = (),
        startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS,
        shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    ) -> AsyncProxySidecar:
        """Start an async sidecar running ``pgsim replay <trace_path>``."""
        return await cls.start(
            upstream,
            binary=binary,
            listen=listen,
            rpc_listen=rpc_listen,
            fault_policy=fault_policy,
            reset_sql=reset_sql,
            trace_out=trace_out,
            replay_trace=trace_path,
            divergence=divergence,
            extra_args=extra_args,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )

    async def __aenter__(self) -> AsyncProxySidecar:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    def _require_running(self) -> _AsyncSidecarRunning:
        if isinstance(self._state, _AsyncSidecarRunning):
            return self._state
        raise SidecarStateError("AsyncProxySidecar has been closed")

    @property
    def ready_event(self) -> ReadyEvent:
        """Parsed ``ready`` NDJSON event emitted by the sidecar on startup."""
        return self._require_running().ready_event

    @property
    def proxy_endpoint(self) -> HostPort:
        """Bound TCP endpoint of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint

    @property
    def proxy_listen(self) -> str:
        """Bound ``host:port`` address of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_listen

    @property
    def proxy_host(self) -> str:
        """Bound host of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint.host

    @property
    def proxy_port(self) -> int:
        """Bound port of the PostgreSQL proxy listener."""
        return self.ready_event.proxy_endpoint.port

    @property
    def rpc_endpoint(self) -> HostPort:
        """Bound TCP endpoint of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint

    @property
    def rpc_listen(self) -> str:
        """Bound ``host:port`` address of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_listen

    @property
    def rpc_host(self) -> str:
        """Bound host of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint.host

    @property
    def rpc_port(self) -> int:
        """Bound port of the NDJSON Control RPC listener."""
        return self.ready_event.rpc_endpoint.port

    @property
    def rpc(self) -> AsyncControlRpcClient:
        """Connected async Control RPC client talking to this sidecar."""
        return self._require_running().rpc

    @property
    def completed_event(self) -> CompletedEvent | None:
        """Parsed ``completed`` NDJSON event emitted on shutdown, if received."""
        return self._completed_ref[0]

    @property
    def last_error(self) -> SidecarError | None:
        """Last ``error`` or post-ready protocol error emitted by the sidecar, if any."""
        return self._error_ref[0]

    def connection_url(self, base_url: PostgresEndpoint | str, app_name: str) -> str:
        """Rewrite ``base_url`` to route through this sidecar with ``app_name``."""
        return (
            PostgresEndpoint.coerce(base_url)
            .with_target(self.proxy_endpoint, app_name)
            .to_url()
        )

    async def worker(self, worker_id: WorkerId | int) -> AsyncWorker:
        """Register ``worker_id`` with the broker and return a bound :class:`AsyncWorker`."""
        running = self._require_running()
        worker = AsyncWorker(
            worker_id,
            running.rpc,
            proxy_endpoint=running.ready_event.proxy_endpoint,
            proxy_url=self._upstream,
        )
        await worker.register()
        return worker

    async def _perform_close(self, state: _AsyncSidecarRunning) -> CompletedEvent | None:
        shutdown_deadline = time.monotonic() + self._shutdown_timeout
        graceful = False
        try:
            rpc_timeout = _close_rpc_timeout(shutdown_deadline, self._shutdown_timeout)
            await state.rpc.shutdown(timeout=rpc_timeout)
            graceful = True
        except (ControlRpcError, OSError):
            pass
        finally:
            await state.rpc.close()

        if state.proc.returncode is None:
            exited = False
            if graceful:
                remaining = max(0.0, shutdown_deadline - time.monotonic())
                if remaining > 0:
                    try:
                        await asyncio.wait_for(state.proc.wait(), timeout=remaining)
                        exited = True
                    except asyncio.TimeoutError:
                        pass
            if not exited:
                try:
                    state.proc.terminate()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(
                        state.proc.wait(),
                        timeout=DEFAULT_TERMINATE_GRACE_SECONDS,
                    )
                    exited = True
                except asyncio.TimeoutError:
                    pass
            if not exited:
                try:
                    state.proc.kill()
                except ProcessLookupError:
                    pass
                await state.proc.wait()

        await asyncio.gather(
            asyncio.wait_for(state.stdout_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
            asyncio.wait_for(state.stderr_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
            return_exceptions=True,
        )
        completed = self._completed_ref[0]
        raw_err = self._error_ref[0]
        final_error = (
            _format_runtime_error(raw_err, self._stderr_tail.text())
            if raw_err is not None and completed is None
            else None
        )
        if final_error is not None:
            self._error_ref[0] = final_error
        self._state = _SidecarClosed(completed_event=completed, error=final_error)
        if final_error is not None and completed is None:
            raise final_error
        return completed

    async def close(self) -> CompletedEvent | None:
        """Gracefully shut down RPC and reap the async sidecar subprocess."""
        state = self._state
        if isinstance(state, _SidecarClosed):
            if state.error is not None and state.completed_event is None:
                raise state.error
            return state.completed_event
        if isinstance(state, _AsyncSidecarClosing):
            return await asyncio.shield(state.task)

        task = asyncio.create_task(self._perform_close(state), name="pgsim-async-sidecar-close")
        task.add_done_callback(lambda t: None if t.cancelled() else t.exception())
        self._state = _AsyncSidecarClosing(task=task)
        return await asyncio.shield(task)
