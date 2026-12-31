"""Optional zero-dependency helpers for using ``pgsim`` with ``pytest``."""

from __future__ import annotations

import importlib
import os
from collections.abc import Callable, Iterator, Sequence
from contextlib import contextmanager
from typing import Literal, Protocol, TypeAlias, cast

from ._protocol import (
    DEFAULT_SHUTDOWN_TIMEOUT_SECONDS,
    DEFAULT_STARTUP_TIMEOUT_SECONDS,
)
from .harness import Harness
from .sidecar import ProxySidecar
from .types import DivergenceModeInput, FaultPolicyInput, PostgresEndpoint

PytestScope: TypeAlias = Literal["session", "package", "module", "class", "function"]

__all__ = [
    "PytestScope",
    "harness_from_env",
    "make_sidecar_fixture",
    "pgsim_sidecar",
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
