"""Environment-driven harness helpers for ``pgsim sweep/shrink/explore/fuzz``."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from types import TracebackType
from typing import TypeVar

from .rpc import AsyncControlRpcClient, ControlRpcClient, DEFAULT_RPC_TIMEOUT_SECONDS
from .types import ActiveWorkers, HarnessEnv, HostPort, PostgresEndpoint, WorkerId
from .worker import AsyncWorker, Worker

T = TypeVar("T")
_HandlerT = TypeVar("_HandlerT")

__all__ = [
    "AsyncHarness",
    "Harness",
    "parse_active_workers",
]


def parse_active_workers(raw: str | None) -> frozenset[int] | None:
    """Parse ``PGSIM_WORKERS`` matching ``spec/vectors/env-parse.json``.

    Returns ``None`` when unset (meaning all workers are active), or a non-empty
    :class:`frozenset` of validated unsigned 32-bit worker IDs.
    """
    parsed = ActiveWorkers.parse(raw)
    if parsed.subset is None:
        return None
    return frozenset(wid.value for wid in parsed.subset)


class _BaseHarness:
    def __init__(self, *, env: HarnessEnv, owns_rpc: bool = True) -> None:
        self._env = env
        self._owns_rpc = owns_rpc

    @property
    def env(self) -> HarnessEnv:
        """Parsed and validated :class:`HarnessEnv` configuration."""
        return self._env

    @property
    def proxy_endpoint(self) -> HostPort:
        """Bound proxy TCP endpoint."""
        return self._env.proxy_addr

    @property
    def proxy_addr(self) -> str:
        """Bound proxy TCP authority string."""
        return self._env.proxy_addr.format_authority()

    @property
    def proxy_endpoint_url(self) -> PostgresEndpoint:
        """Parsed proxy PostgreSQL connection endpoint."""
        return self._env.proxy_url

    @property
    def proxy_url(self) -> str:
        """Proxy PostgreSQL connection URL string."""
        return self._env.proxy_url.to_url()

    @property
    def upstream_endpoint_url(self) -> PostgresEndpoint:
        """Parsed upstream PostgreSQL connection endpoint."""
        return self._env.upstream_url

    @property
    def upstream_url(self) -> str:
        """Upstream PostgreSQL connection URL string."""
        return self._env.upstream_url.to_url()

    @property
    def run_index(self) -> int:
        """Zero-based monotonic run index within the current CLI command."""
        return self._env.run_index

    @property
    def phase(self) -> str:
        """Current execution phase label."""
        return self._env.phase

    @property
    def active_worker_filter(self) -> ActiveWorkers:
        """Typed :class:`ActiveWorkers` subset filter."""
        return self._env.active_workers

    @property
    def active_workers(self) -> frozenset[int] | None:
        """Active worker ID subset, or ``None`` when all workers are active."""
        if self._env.active_workers.subset is None:
            return None
        return frozenset(wid.value for wid in self._env.active_workers.subset)

    def is_worker_active(self, worker_id: WorkerId | int) -> bool:
        """Return ``True`` when ``worker_id`` is included in ``PGSIM_WORKERS`` (or unset)."""
        return self._env.active_workers.includes(WorkerId.coerce(worker_id))

    def _select_active(
        self,
        handlers: Mapping[WorkerId | int, _HandlerT],
    ) -> list[tuple[WorkerId, _HandlerT]]:
        active: list[tuple[WorkerId, _HandlerT]] = []
        seen: set[WorkerId] = set()
        for raw_wid, fn in handlers.items():
            wid = WorkerId.coerce(raw_wid)
            if wid in seen:
                raise ValueError(f"duplicate worker ID {wid.value}")
            seen.add(wid)
            if self._env.active_workers.includes(wid):
                active.append((wid, fn))
        return active


class Harness(_BaseHarness):
    """Synchronous harness connected to an active ``pgsim`` proxy via ``PGSIM_*`` env vars."""

    def __init__(
        self,
        *,
        rpc: ControlRpcClient,
        env: HarnessEnv,
        owns_rpc: bool = True,
    ) -> None:
        super().__init__(env=env, owns_rpc=owns_rpc)
        self.rpc = rpc

    @classmethod
    def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
    ) -> Harness:
        """Eagerly parse ``PGSIM_*`` variables and connect to the Control RPC listener."""
        parsed = HarnessEnv.from_mapping(env)
        rpc = ControlRpcClient.from_addr(parsed.rpc_addr, timeout=timeout)
        return cls(rpc=rpc, env=parsed, owns_rpc=True)

    def __enter__(self) -> Harness:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the owned Control RPC connection."""
        if self._owns_rpc:
            self.rpc.close()

    def worker(self, worker_id: WorkerId | int) -> Worker:
        """Create an unregistered :class:`Worker` bound to this harness's proxy and RPC."""
        return Worker(
            worker_id,
            self.rpc,
            proxy_endpoint=self._env.proxy_addr,
            proxy_url=self._env.proxy_url,
        )

    def run(self, *handlers: Callable[[Worker], T]) -> dict[int, T]:
        """Pre-register and run auto-numbered (1-based) worker callbacks concurrently."""
        return self.run_workers({idx: fn for idx, fn in enumerate(handlers, start=1)})

    def run_workers(
        self,
        handlers: Mapping[WorkerId | int, Callable[[Worker], T]],
    ) -> dict[int, T]:
        """Pre-register all active workers and run their callbacks concurrently in threads.

        Workers excluded by ``PGSIM_WORKERS`` are skipped. Every active worker is registered
        sequentially on the calling thread before any callback runs. Every registered worker
        has ``worker.done()`` invoked in a ``finally`` block, and any exception is propagated.
        """
        active = self._select_active(handlers)
        if not active:
            return {}

        registered: list[tuple[Worker, Callable[[Worker], T]]] = []
        results: dict[int, T] = {}
        first_exc: BaseException | None = None
        try:
            for wid, fn in active:
                worker = self.worker(wid)
                worker.register()
                registered.append((worker, fn))

            def _execute(worker: Worker, fn: Callable[[Worker], T]) -> tuple[int, T]:
                return worker.id, fn(worker)

            with ThreadPoolExecutor(max_workers=len(registered)) as pool:
                futures = [pool.submit(_execute, worker, fn) for worker, fn in registered]
                for fut in as_completed(futures):
                    try:
                        wid_value, value = fut.result()
                        results[wid_value] = value
                    except BaseException as exc:
                        if first_exc is None:
                            first_exc = exc
        finally:
            for worker, _ in registered:
                try:
                    worker.done()
                except Exception:
                    pass

        if first_exc is not None:
            raise first_exc
        return results


class AsyncHarness(_BaseHarness):
    """Asynchronous ``asyncio`` harness connected via ``PGSIM_*`` environment variables."""

    def __init__(
        self,
        *,
        rpc: AsyncControlRpcClient,
        env: HarnessEnv,
        owns_rpc: bool = True,
    ) -> None:
        super().__init__(env=env, owns_rpc=owns_rpc)
        self.rpc = rpc

    @classmethod
    async def from_env(
        cls,
        env: Mapping[str, str] | None = None,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
    ) -> AsyncHarness:
        """Eagerly parse ``PGSIM_*`` variables and connect asynchronously to Control RPC."""
        parsed = HarnessEnv.from_mapping(env)
        rpc = await AsyncControlRpcClient.from_addr(parsed.rpc_addr, timeout=timeout)
        return cls(rpc=rpc, env=parsed, owns_rpc=True)

    async def __aenter__(self) -> AsyncHarness:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def close(self) -> None:
        """Close the owned async Control RPC connection."""
        if self._owns_rpc:
            await self.rpc.close()

    def worker(self, worker_id: WorkerId | int) -> AsyncWorker:
        """Create an unregistered :class:`AsyncWorker` bound to this harness."""
        return AsyncWorker(
            worker_id,
            self.rpc,
            proxy_endpoint=self._env.proxy_addr,
            proxy_url=self._env.proxy_url,
        )

    async def run(
        self,
        *handlers: Callable[[AsyncWorker], Awaitable[T]],
    ) -> dict[int, T]:
        """Pre-register and run auto-numbered (1-based) async worker callbacks concurrently."""
        return await self.run_workers({idx: fn for idx, fn in enumerate(handlers, start=1)})

    async def run_workers(
        self,
        handlers: Mapping[WorkerId | int, Callable[[AsyncWorker], Awaitable[T]]],
    ) -> dict[int, T]:
        """Pre-register all active async workers and run callbacks via ``asyncio.gather``."""
        active = self._select_active(handlers)
        if not active:
            return {}

        registered: list[tuple[AsyncWorker, Callable[[AsyncWorker], Awaitable[T]]]] = []
        results: dict[int, T] = {}
        first_exc: BaseException | None = None
        try:
            for wid, fn in active:
                worker = self.worker(wid)
                await worker.register()
                registered.append((worker, fn))

            async def _execute(
                worker: AsyncWorker,
                fn: Callable[[AsyncWorker], Awaitable[T]],
            ) -> tuple[int, T]:
                return worker.id, await fn(worker)

            outcomes = await asyncio.gather(
                *(_execute(worker, fn) for worker, fn in registered),
                return_exceptions=True,
            )
            for outcome in outcomes:
                if isinstance(outcome, BaseException):
                    if first_exc is None:
                        first_exc = outcome
                else:
                    wid_value, value = outcome
                    results[wid_value] = value
        finally:
            for worker, _ in registered:
                try:
                    await worker.done()
                except Exception:
                    pass

        if first_exc is not None:
            raise first_exc
        return results
