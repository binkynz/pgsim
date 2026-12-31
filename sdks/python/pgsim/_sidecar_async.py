"""Asynchronous subprocess lifecycle manager for ``pgsim proxy`` and ``pgsim replay``."""

from __future__ import annotations

import asyncio
import os
import signal
import time
from collections.abc import Sequence
from types import TracebackType

from ._protocol import (
    CompletedEvent,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS,
    DEFAULT_TERMINATE_GRACE_SECONDS,
    ErrorEvent,
    MAX_STDERR_TAIL_BYTES,
    ReadyEvent,
    SidecarEvent,
    parse_sidecar_event_line,
)
from ._runner_exec import (
    _PROCESS_GROUP_POLL_INTERVAL_SECONDS,
    _is_process_group_alive,
    _register_process_group,
    _signal_pgid,
    _signal_process_group,
    _unregister_process_group,
)
from ._sidecar_common import (
    SidecarConfig,
    _AsyncSidecarClosing,
    _AsyncSidecarRunning,
    _AsyncSidecarState,
    _BaseProxySidecar,
    _EventState,
    _READ_CHUNK_BYTES,
    _SidecarClosed,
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
from .rpc import AsyncControlRpcClient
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
from .worker import AsyncWorker

__all__ = ["AsyncProxySidecar"]


async def _reap_async_process(
    proc: asyncio.subprocess.Process,
    *,
    graceful: bool,
    shutdown_deadline: float,
) -> None:
    pgid = getattr(proc, "pid", 0)
    try:
        if graceful and proc.returncode is None:
            remaining = max(0.0, shutdown_deadline - time.monotonic())
            if remaining > 0:
                try:
                    await asyncio.wait_for(proc.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    pass

        if os.name == "posix" and pgid > 0:
            if _is_process_group_alive(pgid):
                if not _signal_pgid(pgid, signal.SIGTERM) and proc.returncode is None:
                    try:
                        proc.terminate()
                    except ProcessLookupError:
                        pass
                term_deadline = time.monotonic() + DEFAULT_TERMINATE_GRACE_SECONDS
                while _is_process_group_alive(pgid):
                    if proc.returncode is None:
                        try:
                            await asyncio.wait_for(
                                proc.wait(),
                                timeout=min(
                                    _PROCESS_GROUP_POLL_INTERVAL_SECONDS,
                                    max(0.001, term_deadline - time.monotonic()),
                                ),
                            )
                        except asyncio.TimeoutError:
                            pass
                    else:
                        await asyncio.sleep(
                            min(
                                _PROCESS_GROUP_POLL_INTERVAL_SECONDS,
                                max(0.0, term_deadline - time.monotonic()),
                            )
                        )
                    if time.monotonic() >= term_deadline:
                        break
                if _is_process_group_alive(pgid):
                    if not _signal_pgid(pgid, signal.SIGKILL) and proc.returncode is None:
                        try:
                            proc.kill()
                        except ProcessLookupError:
                            pass
            if proc.returncode is None:
                await proc.wait()
            return

        if proc.returncode is not None:
            return
        _signal_process_group(proc, signal.SIGTERM)
        try:
            await asyncio.wait_for(
                proc.wait(),
                timeout=DEFAULT_TERMINATE_GRACE_SECONDS,
            )
            return
        except asyncio.TimeoutError:
            pass
        _signal_process_group(proc, signal.SIGKILL)
        await proc.wait()
    finally:
        _unregister_process_group(pgid)


class AsyncProxySidecar(_BaseProxySidecar):
    """Asynchronous ``asyncio`` lifecycle manager for ``pgsim proxy`` / ``pgsim replay``."""

    def __init__(
        self,
        proc: asyncio.subprocess.Process,
        ready_event: ReadyEvent,
        rpc: AsyncControlRpcClient,
        *,
        stdout_task: asyncio.Task[None],
        stderr_task: asyncio.Task[None],
        events: _EventState,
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
        self._events = events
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
                start_new_session=(os.name == "posix"),
            )
            _register_process_group(getattr(proc, "pid", 0))
        except OSError as exc:
            raise SidecarStartupError(f"failed to spawn pgsim proxy: {exc}") from exc

        stdout_pipe = proc.stdout
        stderr_pipe = proc.stderr
        if stdout_pipe is None or stderr_pipe is None:
            await _reap_async_process(
                proc,
                graceful=False,
                shutdown_deadline=time.monotonic() + config.shutdown_timeout,
            )
            raise SidecarStartupError("pgsim proxy subprocess did not expose stdout/stderr pipes")

        loop = asyncio.get_running_loop()
        ready_future: asyncio.Future[ReadyEvent] = loop.create_future()
        events = _EventState()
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

        def _record_post_ready_error_and_abort(err: SidecarError) -> None:
            if events.error is None:
                events.error = err
            if events.rpc is not None:
                events.rpc._abort()

        async def _discard_until_newline(consumed: int) -> None:
            if consumed > 0:
                try:
                    await stdout_pipe.readexactly(consumed)
                except asyncio.IncompleteReadError:
                    return
            while True:
                try:
                    await stdout_pipe.readuntil(b"\n")
                    return
                except asyncio.IncompleteReadError:
                    return
                except asyncio.LimitOverrunError as exc:
                    if exc.consumed > 0:
                        try:
                            await stdout_pipe.readexactly(exc.consumed)
                        except asyncio.IncompleteReadError:
                            return
                    else:
                        chunk = await stdout_pipe.read(1)
                        if not chunk:
                            return

        async def _drain_stdout() -> None:
            max_line_bytes = DEFAULT_MAX_LINE_BYTES
            try:
                while True:
                    eof_partial = False
                    try:
                        raw = await stdout_pipe.readuntil(b"\n")
                    except asyncio.IncompleteReadError as exc:
                        raw = exc.partial
                        if not raw:
                            break
                        eof_partial = True
                    except asyncio.LimitOverrunError as exc:
                        err = SidecarProtocolError(
                            f"pgsim proxy stdout line exceeded maximum size: {exc}"
                        )
                        if not ready_future.done():
                            ready_future.set_exception(err)
                        else:
                            _record_post_ready_error_and_abort(err)
                        await _discard_until_newline(exc.consumed)
                        continue
                    try:
                        event: SidecarEvent | None = parse_sidecar_event_line(
                            raw, max_line_bytes
                        )
                    except (ProtocolMismatchError, SidecarProtocolError) as exc:
                        if not ready_future.done():
                            ready_future.set_exception(exc)
                        elif isinstance(exc, SidecarProtocolError):
                            _record_post_ready_error_and_abort(exc)
                        if eof_partial:
                            break
                        continue

                    if event is not None:
                        if isinstance(event, ReadyEvent):
                            if not ready_future.done():
                                ready_future.set_result(event)
                        elif isinstance(event, CompletedEvent):
                            events.completed = event
                        elif isinstance(event, ErrorEvent):
                            err = _error_from_event(event)
                            if not ready_future.done():
                                if events.error is None:
                                    events.error = err
                                ready_future.set_exception(err)
                            else:
                                _record_post_ready_error_and_abort(err)
                    if eof_partial:
                        break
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
            await _reap_async_process(
                proc,
                graceful=False,
                shutdown_deadline=time.monotonic() + config.shutdown_timeout,
            )
            await asyncio.gather(
                asyncio.wait_for(stdout_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
                asyncio.wait_for(stderr_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
                return_exceptions=True,
            )
            return stderr_tail.text()

        deadline = time.monotonic() + config.startup_timeout
        try:
            ready = await asyncio.wait_for(ready_future, timeout=config.startup_timeout)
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

        try:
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
        except TimeoutError as exc:
            stderr = await _cleanup()
            detail = _format_stderr_detail(stderr)
            raise TimeoutError(
                f"timed out after {config.startup_timeout:.1f}s "
                f"connecting to pgsim Control RPC{detail}"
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

        events.rpc = rpc
        if events.error is not None and events.completed is None:
            await rpc.close()
            stderr = await _cleanup()
            raise _format_runtime_error(events.error, stderr)
        return cls(
            proc,
            ready,
            rpc,
            stdout_task=stdout_task,
            stderr_task=stderr_task,
            events=events,
            stderr_tail=stderr_tail,
            shutdown_timeout=config.shutdown_timeout,
            upstream=config.upstream,
        )

    @classmethod
    async def start(
        cls,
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
        return await cls.from_config(config)

    @classmethod
    async def replay(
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
    ) -> AsyncProxySidecar:
        """Start an async sidecar running ``pgsim replay <trace_path>``."""
        return await cls.start(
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
    def rpc(self) -> AsyncControlRpcClient:
        """Connected async Control RPC client talking to this sidecar."""
        return self._require_running().rpc

    @property
    def completed_event(self) -> CompletedEvent | None:
        """Parsed ``completed`` NDJSON event emitted on shutdown, if received."""
        return self._events.completed

    @property
    def last_error(self) -> SidecarError | None:
        """Last ``error`` or post-ready protocol error emitted by the sidecar, if any."""
        return self._events.error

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

        await _reap_async_process(
            state.proc,
            graceful=graceful,
            shutdown_deadline=shutdown_deadline,
        )
        await asyncio.gather(
            asyncio.wait_for(state.stdout_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
            asyncio.wait_for(state.stderr_task, timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS),
            return_exceptions=True,
        )
        completed = self._events.completed
        raw_err = self._events.error
        final_error = (
            _format_runtime_error(raw_err, self._stderr_tail.text())
            if raw_err is not None and completed is None
            else None
        )
        if final_error is not None:
            self._events.error = final_error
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
