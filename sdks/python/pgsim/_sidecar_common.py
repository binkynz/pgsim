"""Shared sidecar configuration ADTs, lifecycle states, and helpers."""

from __future__ import annotations

import asyncio
import os
import subprocess
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass, field
from typing import Final, TypeAlias

from ._protocol import (
    CompletedEvent,
    DEFAULT_MIN_CLOSE_RPC_TIMEOUT_SECONDS,
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
    ErrorEvent,
    MAX_STDERR_TAIL_BYTES,
    ReadyEvent,
    _validate_timeout,
)
from ._runner_exec import (
    _ParsedClockConfig,
    _ParsedExternalFaultSpec,
    _ParsedTlsConfig,
    _append_external_fault_args,
    _parse_external_fault_specs,
    _validate_extra_args,
    _validate_fault_spec,
    _validate_fault_specs,
    _validate_optional_trace_out,
)
from .binary import resolve_binary
from .errors import SidecarError, SidecarProtocolError, SidecarStartupError
from .rpc import AsyncControlRpcClient, ControlRpcClient
from .types import (
    AttributionMode,
    AttributionModeInput,
    DivergenceMode,
    DivergenceModeInput,
    FaultPolicy,
    FaultPolicyInput,
    HostPort,
    ListenAddress,
    MAX_WORKER_ID,
    PostgresEndpoint,
    UpstreamTlsMode,
    UpstreamTlsModeInput,
    _MAX_U64,
    _validate_non_bool_int_range,
)

_READ_CHUNK_BYTES: Final[int] = 4096
_DEFAULT_LISTEN: Final[ListenAddress] = ListenAddress("127.0.0.1", 0)

__all__ = [
    "ProxyMode",
    "ReplayMode",
    "SidecarConfig",
    "SidecarMode",
]


class _TailBuffer:
    """Bounded trailing byte buffer keeping only the most recent ``max_bytes`` bytes."""

    __slots__ = ("_buf", "_max_bytes")

    def __init__(self, max_bytes: int = MAX_STDERR_TAIL_BYTES) -> None:
        _validate_non_bool_int_range(max_bytes, "max_bytes", minimum=1)
        self._max_bytes = max_bytes
        self._buf = bytearray()

    def append(self, chunk: bytes) -> None:
        """Append ``chunk`` and discard oldest bytes if capacity is exceeded."""
        if not chunk:
            return
        if len(chunk) >= self._max_bytes:
            self._buf[:] = chunk[-self._max_bytes :]
            return
        self._buf.extend(chunk)
        overflow = len(self._buf) - self._max_bytes
        if overflow > 0:
            del self._buf[:overflow]

    def text(self) -> str:
        """Decode the retained tail bytes as stripped UTF-8 with replacement."""
        return self._buf.decode("utf-8", errors="replace").strip()


@dataclass(frozen=True, slots=True)
class ProxyMode:
    """Configuration specific to ``pgsim proxy`` runs."""

    seed: int | None = None
    max_preemptions: int | None = None
    yield_budget: int | None = None
    faults: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.seed is not None:
            _validate_non_bool_int_range(self.seed, "seed", minimum=0, maximum=_MAX_U64)
        if self.max_preemptions is not None:
            _validate_non_bool_int_range(
                self.max_preemptions, "max_preemptions", minimum=0, maximum=MAX_WORKER_ID
            )
        if self.yield_budget is not None:
            _validate_non_bool_int_range(self.yield_budget, "yield_budget", minimum=1)
        if not isinstance(self.faults, tuple) or not all(
            isinstance(fault, str) for fault in self.faults
        ):
            raise ValueError("faults must be a tuple of strings")
        for fault in self.faults:
            _validate_fault_spec(fault)


@dataclass(frozen=True, slots=True)
class ReplayMode:
    """Configuration specific to ``pgsim replay <trace_path>`` runs."""

    trace_path: str
    divergence: DivergenceMode | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.trace_path, str) or not self.trace_path.strip():
            raise ValueError("replay_trace must not be empty")
        if self.divergence is not None:
            object.__setattr__(self, "divergence", DivergenceMode.coerce(self.divergence))


SidecarMode: TypeAlias = ProxyMode | ReplayMode


@dataclass(frozen=True, slots=True)
class SidecarConfig:
    """Validated immutable configuration for spawning ``pgsim proxy`` or ``pgsim replay``."""

    upstream: PostgresEndpoint
    binary: str
    mode: SidecarMode = ProxyMode()
    listen: ListenAddress = _DEFAULT_LISTEN
    rpc_listen: ListenAddress = _DEFAULT_LISTEN
    fault_policy: FaultPolicy | None = None
    attribution: AttributionMode | None = None
    clock_initial_us: int | None = None
    clock_step_us: int | None = None
    upstream_tls: UpstreamTlsMode | None = None
    upstream_ca_cert: str | None = None
    client_tls_cert: str | None = None
    client_tls_key: str | None = None
    external_faults: tuple[str, ...] = ()
    setup_sql: str | None = None
    reset_sql: str | None = None
    trace_out: str | None = None
    extra_args: tuple[str, ...] = ()
    startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS
    shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS
    _parsed_clock: _ParsedClockConfig = field(init=False, repr=False, compare=False)
    _parsed_tls: _ParsedTlsConfig = field(init=False, repr=False, compare=False)
    _parsed_external_faults: tuple[_ParsedExternalFaultSpec, ...] = field(
        init=False, repr=False, compare=False
    )

    def __post_init__(self) -> None:
        if not isinstance(self.upstream, PostgresEndpoint):
            raise ValueError(f"upstream must be a PostgresEndpoint, got {self.upstream!r}")
        if not isinstance(self.binary, str) or not self.binary.strip():
            raise ValueError("sidecar binary path must not be empty")
        if not isinstance(self.mode, (ProxyMode, ReplayMode)):
            raise ValueError(
                f"mode must be ProxyMode or ReplayMode, got {type(self.mode).__name__}"
            )
        object.__setattr__(self, "listen", ListenAddress.coerce(self.listen))
        object.__setattr__(self, "rpc_listen", ListenAddress.coerce(self.rpc_listen))
        if self.fault_policy is not None:
            object.__setattr__(self, "fault_policy", FaultPolicy.coerce(self.fault_policy))
        if self.attribution is not None:
            object.__setattr__(
                self, "attribution", AttributionMode.coerce(self.attribution)
            )
        parsed_clock = _ParsedClockConfig.parse(
            self.clock_initial_us,
            self.clock_step_us,
            type_error=ValueError,
        )
        object.__setattr__(self, "_parsed_clock", parsed_clock)
        parsed_tls = _ParsedTlsConfig.parse(
            upstream_tls=self.upstream_tls,
            upstream_ca_cert=self.upstream_ca_cert,
            client_tls_cert=self.client_tls_cert,
            client_tls_key=self.client_tls_key,
        )
        object.__setattr__(self, "upstream_tls", parsed_tls.upstream_tls)
        object.__setattr__(self, "upstream_ca_cert", parsed_tls.upstream_ca_cert)
        object.__setattr__(self, "client_tls_cert", parsed_tls.client_tls_cert)
        object.__setattr__(self, "client_tls_key", parsed_tls.client_tls_key)
        object.__setattr__(self, "_parsed_tls", parsed_tls)
        if not isinstance(self.external_faults, tuple) or not all(
            isinstance(spec, str) for spec in self.external_faults
        ):
            raise ValueError("external_faults must be a tuple of strings")
        parsed_external_faults = _parse_external_fault_specs(self.external_faults)
        object.__setattr__(self, "_parsed_external_faults", parsed_external_faults)
        if self.trace_out is not None and (
            not isinstance(self.trace_out, str) or not self.trace_out.strip()
        ):
            raise ValueError("trace_out must not be empty")
        if not isinstance(self.extra_args, tuple) or not all(
            isinstance(arg, str) for arg in self.extra_args
        ):
            raise ValueError("extra_args must be a tuple of strings")
        if any(arg == "--" for arg in self.extra_args):
            raise ValueError("extra_args must not contain '--'")
        _validate_timeout(self.startup_timeout, "startup_timeout")
        _validate_timeout(self.shutdown_timeout, "shutdown_timeout")

    @classmethod
    def _from_parsed(
        cls,
        *,
        upstream: PostgresEndpoint,
        binary: str,
        mode: SidecarMode,
        listen: ListenAddress,
        rpc_listen: ListenAddress,
        fault_policy: FaultPolicy | None,
        attribution: AttributionMode | None,
        parsed_clock: _ParsedClockConfig,
        parsed_tls: _ParsedTlsConfig,
        parsed_external_faults: tuple[_ParsedExternalFaultSpec, ...],
        setup_sql: str | None,
        reset_sql: str | None,
        trace_out: str | None,
        extra_args: tuple[str, ...],
        startup_timeout: float,
        shutdown_timeout: float,
    ) -> SidecarConfig:
        """Construct a :class:`SidecarConfig` from pre-validated components without re-parsing."""
        cfg = object.__new__(cls)
        object.__setattr__(cfg, "upstream", upstream)
        object.__setattr__(cfg, "binary", binary)
        object.__setattr__(cfg, "mode", mode)
        object.__setattr__(cfg, "listen", listen)
        object.__setattr__(cfg, "rpc_listen", rpc_listen)
        object.__setattr__(cfg, "fault_policy", fault_policy)
        object.__setattr__(cfg, "attribution", attribution)
        object.__setattr__(cfg, "clock_initial_us", parsed_clock.clock_initial_us)
        object.__setattr__(cfg, "clock_step_us", parsed_clock.clock_step_us)
        object.__setattr__(cfg, "upstream_tls", parsed_tls.upstream_tls)
        object.__setattr__(cfg, "upstream_ca_cert", parsed_tls.upstream_ca_cert)
        object.__setattr__(cfg, "client_tls_cert", parsed_tls.client_tls_cert)
        object.__setattr__(cfg, "client_tls_key", parsed_tls.client_tls_key)
        object.__setattr__(
            cfg,
            "external_faults",
            tuple(spec.to_cli_arg() for spec in parsed_external_faults),
        )
        object.__setattr__(cfg, "setup_sql", setup_sql)
        object.__setattr__(cfg, "reset_sql", reset_sql)
        object.__setattr__(cfg, "trace_out", trace_out)
        object.__setattr__(cfg, "extra_args", extra_args)
        object.__setattr__(cfg, "startup_timeout", startup_timeout)
        object.__setattr__(cfg, "shutdown_timeout", shutdown_timeout)
        object.__setattr__(cfg, "_parsed_clock", parsed_clock)
        object.__setattr__(cfg, "_parsed_tls", parsed_tls)
        object.__setattr__(cfg, "_parsed_external_faults", parsed_external_faults)
        return cfg

    @classmethod
    def create(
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
    ) -> SidecarConfig:
        """Build a validated :class:`SidecarConfig`, rejecting illegal cross-mode options."""
        resolved_binary = resolve_binary(binary)
        faults_tuple = tuple(_validate_fault_specs(faults))
        parsed_external_faults = _parse_external_fault_specs(external_faults)
        extra_args_tuple = tuple(_validate_extra_args(extra_args))
        validated_trace_out = _validate_optional_trace_out(trace_out)
        parsed_clock = _ParsedClockConfig.parse(
            clock_initial_us,
            clock_step_us,
            type_error=ValueError,
        )
        parsed_tls = _ParsedTlsConfig.parse(
            upstream_tls=upstream_tls,
            upstream_ca_cert=upstream_ca_cert,
            client_tls_cert=client_tls_cert,
            client_tls_key=client_tls_key,
        )
        if setup_sql is not None and not isinstance(setup_sql, str):
            raise TypeError(f"setup_sql must be a str or None, got {type(setup_sql).__name__}")
        if reset_sql is not None and not isinstance(reset_sql, str):
            raise TypeError(f"reset_sql must be a str or None, got {type(reset_sql).__name__}")
        _validate_timeout(startup_timeout, "startup_timeout")
        _validate_timeout(shutdown_timeout, "shutdown_timeout")
        mode: SidecarMode
        if replay_trace is not None:
            if (
                seed is not None
                or max_preemptions is not None
                or yield_budget is not None
                or faults_tuple
            ):
                raise ValueError(
                    "replay_trace cannot be combined with proxy-only options "
                    "(seed, max_preemptions, yield_budget, faults)"
                )
            trace_str = os.fspath(replay_trace)
            parsed_divergence = (
                DivergenceMode.coerce(divergence) if divergence is not None else None
            )
            mode = ReplayMode(trace_path=trace_str, divergence=parsed_divergence)
        else:
            if divergence is not None:
                raise ValueError("divergence can only be set when replay_trace is provided")
            mode = ProxyMode(
                seed=seed,
                max_preemptions=max_preemptions,
                yield_budget=yield_budget,
                faults=faults_tuple,
            )

        return cls._from_parsed(
            upstream=PostgresEndpoint.coerce(upstream),
            binary=resolved_binary,
            mode=mode,
            listen=ListenAddress.coerce(listen),
            rpc_listen=ListenAddress.coerce(rpc_listen),
            fault_policy=FaultPolicy.coerce(fault_policy) if fault_policy is not None else None,
            attribution=(
                AttributionMode.coerce(attribution) if attribution is not None else None
            ),
            parsed_clock=parsed_clock,
            parsed_tls=parsed_tls,
            parsed_external_faults=parsed_external_faults,
            setup_sql=setup_sql,
            reset_sql=reset_sql,
            trace_out=validated_trace_out,
            extra_args=extra_args_tuple,
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )

    def build_command(self) -> tuple[str, ...]:
        """Build the immutable ``argv`` tuple for launching ``pgsim proxy`` or ``pgsim replay``."""
        upstream_url = self.upstream.to_url()
        listen_addr = self.listen.format_authority()
        rpc_listen_addr = self.rpc_listen.format_authority()

        match self.mode:
            case ReplayMode(trace_path=trace_path, divergence=divergence):
                cmd: list[str] = [
                    self.binary,
                    "replay",
                    trace_path,
                    "--listen",
                    listen_addr,
                    "--rpc-listen",
                    rpc_listen_addr,
                    "--upstream",
                    upstream_url,
                ]
                if divergence is not None:
                    cmd.extend(["--divergence", divergence.value])
            case ProxyMode(
                seed=seed,
                max_preemptions=max_preemptions,
                yield_budget=yield_budget,
                faults=faults,
            ):
                cmd = [
                    self.binary,
                    "proxy",
                    "--listen",
                    listen_addr,
                    "--rpc-listen",
                    rpc_listen_addr,
                    "--upstream",
                    upstream_url,
                ]
                if seed is not None:
                    cmd.extend(["--seed", str(seed)])
                if max_preemptions is not None:
                    cmd.extend(["--max-preemptions", str(max_preemptions)])
                if yield_budget is not None:
                    cmd.extend(["--yield-budget", str(yield_budget)])
                for fault in faults:
                    cmd.extend(["--fault", fault])

        if self.fault_policy is not None:
            cmd.extend(["--fault-policy", self.fault_policy.value])
        if self.attribution is not None:
            cmd.extend(["--attribution", self.attribution.value])
        self._parsed_clock.append_args(cmd)
        self._parsed_tls.append_args(cmd)
        _append_external_fault_args(cmd, self._parsed_external_faults)
        if self.setup_sql is not None:
            cmd.extend(["--setup-sql", self.setup_sql])
        if self.reset_sql is not None:
            cmd.extend(["--reset-sql", self.reset_sql])
        if self.trace_out is not None:
            cmd.extend(["--trace-out", self.trace_out])
        cmd.extend(self.extra_args)
        return tuple(cmd)


@dataclass(slots=True)
class _EventState:
    """Shared mutable event holder for async stdout drain tasks."""

    completed: CompletedEvent | None = None
    error: SidecarError | None = None
    rpc: AsyncControlRpcClient | None = None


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


class _BaseProxySidecar:
    """Shared read-only endpoint properties and URL rewriter for sync and async sidecars."""

    @property
    def ready_event(self) -> ReadyEvent:
        """Parsed ``ready`` NDJSON event emitted by the sidecar on startup."""
        raise NotImplementedError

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

    def connection_url(self, base_url: PostgresEndpoint | str, app_name: str) -> str:
        """Rewrite ``base_url`` to route through this sidecar with ``app_name``."""
        return (
            PostgresEndpoint.coerce(base_url)
            .with_target(self.proxy_endpoint, app_name)
            .to_url()
        )
