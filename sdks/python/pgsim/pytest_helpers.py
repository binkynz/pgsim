"""Optional zero-dependency helpers for using ``pgsim`` with ``pytest``."""

from __future__ import annotations

import importlib
import os
from collections.abc import Callable, Iterator, Mapping, Sequence
from contextlib import contextmanager
from typing import Any, Literal, Protocol, TypeAlias, TypedDict, cast

from ._protocol import (
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
)
from .harness import Harness
from .runner import VerifyResult, verify
from .sidecar import ProxySidecar
from .types import (
    AttributionModeInput,
    DivergenceModeInput,
    FaultPolicyInput,
    NonEmptyCommand,
    PostgresEndpoint,
    UpstreamTlsModeInput,
    VerifyTraceStatus,
)

PytestScope: TypeAlias = Literal["session", "package", "module", "class", "function"]


class VerifyOptions(TypedDict, total=False):
    """Keyword options forwarded to :func:`pgsim.verify`."""

    upstream: PostgresEndpoint | str | None
    setup_sql: str | None
    reset_sql: str | None
    fault_policy: FaultPolicyInput | None
    attribution: AttributionModeInput | None
    clock_initial_us: int | None
    clock_step_us: int | None
    upstream_tls: UpstreamTlsModeInput | None
    upstream_ca_cert: str | os.PathLike[str] | None
    client_tls_cert: str | os.PathLike[str] | None
    client_tls_key: str | os.PathLike[str] | None
    external_faults: Sequence[str]
    divergence: DivergenceModeInput | None
    fail_fast: bool
    binary: str | None
    env: Mapping[str, str] | None
    extra_args: Sequence[str]
    cwd: str | os.PathLike[str] | None
    timeout: float


__all__ = [
    "PytestScope",
    "VerifyOptions",
    "assert_traces_pass",
    "format_verify_failure",
    "harness_from_env",
    "make_sidecar_fixture",
    "pgsim_sidecar",
    "replay_traces",
]


class _PytestFixtureDecorator(Protocol):
    def __call__(
        self,
        fn: Callable[[], Iterator[ProxySidecar]],
    ) -> Callable[[], Iterator[ProxySidecar]]: ...


class _PytestModule(Protocol):
    def fixture(self, *, scope: PytestScope = ...) -> _PytestFixtureDecorator: ...


@contextmanager
def pgsim_sidecar(
    upstream: PostgresEndpoint | str,
    *,
    binary: str | None = None,
    listen: str = "127.0.0.1:0",
    rpc_listen: str = "127.0.0.1:0",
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
) -> Iterator[ProxySidecar]:
    """Context manager yielding a started :class:`ProxySidecar` and cleaning it up on exit."""
    with ProxySidecar(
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
    ) as sidecar:
        yield sidecar


def make_sidecar_fixture(
    upstream: PostgresEndpoint | str,
    *,
    scope: PytestScope = "function",
    binary: str | None = None,
    listen: str = "127.0.0.1:0",
    rpc_listen: str = "127.0.0.1:0",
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
) -> Callable[[], Iterator[ProxySidecar]]:
    """Create a ``pytest.fixture`` factory when ``pytest`` is installed.

    Raises :class:`ImportError` with a clear message if ``pytest`` is unavailable.
    """
    try:
        pytest_mod = cast(_PytestModule, importlib.import_module("pytest"))
    except ImportError as exc:
        raise ImportError(
            "pytest is required to use make_sidecar_fixture; install pytest to enable it"
        ) from exc

    def _fixture() -> Iterator[ProxySidecar]:
        with pgsim_sidecar(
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
        ) as sidecar:
            yield sidecar

    return pytest_mod.fixture(scope=scope)(_fixture)


def harness_from_env() -> Harness:
    """Return a connected :class:`Harness` for use inside ``pytest``-driven worker runs."""
    return Harness.from_env()


def format_verify_failure(
    trace_dir: str | os.PathLike[str],
    result: VerifyResult,
) -> str:
    """Format a human-readable failure summary for a non-passing :class:`VerifyResult`."""
    dir_str = os.fspath(trace_dir)
    lines = [
        f"pgsim verify failed for {dir_str!r}: "
        f"{result.failed_count}/{result.traces_replayed} trace(s) failed "
        f"({result.passed_count} passed, exit_code={result.returncode})"
    ]
    for entry in result.results:
        if entry.status != VerifyTraceStatus.PASSED:
            detail = f"  - {entry.name} ({entry.status.value})"
            if entry.reason:
                detail += f": {entry.reason}"
            if entry.harness_exit_code is not None:
                detail += f" [exit={entry.harness_exit_code}]"
            lines.append(detail)
            if entry.harness_stdout_tail and entry.harness_stdout_tail.strip():
                lines.append(f"    stdout: {entry.harness_stdout_tail.strip()}")
            if entry.harness_stderr_tail and entry.harness_stderr_tail.strip():
                lines.append(f"    stderr: {entry.harness_stderr_tail.strip()}")
    return "\n".join(lines)


def replay_traces(
    trace_dir: str | os.PathLike[str],
    command: NonEmptyCommand | Sequence[str],
    **kwargs: Any,
) -> VerifyResult:
    """Replay every ``.trace`` v1 file in ``trace_dir`` and return a :class:`VerifyResult`.

    Accepts the same keyword options as :func:`pgsim.verify` (see :class:`VerifyOptions`).
    """
    return verify(trace_dir, command, **kwargs)


def assert_traces_pass(
    trace_dir: str | os.PathLike[str],
    command: NonEmptyCommand | Sequence[str],
    **kwargs: Any,
) -> VerifyResult:
    """Replay ``trace_dir`` and raise :class:`AssertionError` if any trace fails.

    Accepts the same keyword options as :func:`pgsim.verify` (see :class:`VerifyOptions`).
    Returns the passing :class:`VerifyResult` when every trace succeeds.
    """
    result = replay_traces(trace_dir, command, **kwargs)
    if not result.ok:
        raise AssertionError(format_verify_failure(trace_dir, result))
    return result
