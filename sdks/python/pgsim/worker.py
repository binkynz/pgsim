"""High-level sync and async Worker handles for pgsim deterministic simulations."""

from __future__ import annotations

from collections.abc import Sequence
from typing import TypeVar

from .rpc import AsyncControlRpcClient, ControlRpcClient
from .types import (
    APP_NAME_PREFIX,
    CheckpointLabel,
    ChoiceDomain,
    EffectLabel,
    ExternalFault,
    HostPort,
    PostgresEndpoint,
    VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    WorkerId,
)

T = TypeVar("T")

__all__ = [
    "APP_NAME_PREFIX",
    "AsyncWorker",
    "VIRTUAL_CLOCK_SEARCH_PATH_SQL",
    "Worker",
]


def _resolve_proxy_endpoint(
    *,
    proxy_endpoint: HostPort | None,
    proxy_addr: HostPort | str | None,
    proxy_host: str | None,
    proxy_port: int | None,
) -> HostPort | None:
    specified = int(proxy_endpoint is not None) + int(proxy_addr is not None) + int(
        proxy_host is not None or proxy_port is not None
    )
    if specified > 1:
        raise ValueError(
            "specify at most one of proxy_endpoint, proxy_addr, or proxy_host/proxy_port"
        )
    if proxy_endpoint is not None:
        return HostPort.coerce(proxy_endpoint)
    if proxy_addr is not None:
        return HostPort.coerce(proxy_addr)
    if proxy_host is not None or proxy_port is not None:
        if proxy_host is None or proxy_port is None:
            raise ValueError("both proxy_host and proxy_port must be provided together")
        return HostPort(host=proxy_host, port=proxy_port)
    return None


def _prepare_choice_domain(options: Sequence[object]) -> ChoiceDomain:
    if isinstance(options, (str, bytes)):
        raise TypeError("any_choice expects a sequence of options, not a raw str/bytes")
    count = len(options)
    if count == 0:
        raise ValueError("any_choice requires a non-empty sequence")
    return ChoiceDomain(count)


class _BaseWorker:
    def __init__(
        self,
        worker_id: WorkerId | int,
        *,
        proxy_endpoint: HostPort | None = None,
        proxy_addr: HostPort | str | None = None,
        proxy_host: str | None = None,
        proxy_port: int | None = None,
        proxy_url: PostgresEndpoint | str | None = None,
    ) -> None:
        self._id = WorkerId.coerce(worker_id)
        self._proxy_endpoint = _resolve_proxy_endpoint(
            proxy_endpoint=proxy_endpoint,
            proxy_addr=proxy_addr,
            proxy_host=proxy_host,
            proxy_port=proxy_port,
        )
        self._proxy_url = (
            PostgresEndpoint.coerce(proxy_url) if proxy_url is not None else None
        )

    @property
    def id(self) -> int:
        """Numeric worker identifier."""
        return self._id.value

    @property
    def worker_id(self) -> WorkerId:
        """Typed :class:`WorkerId` identifier."""
        return self._id

    @property
    def proxy_endpoint(self) -> HostPort | None:
        """Configured proxy TCP endpoint, if any."""
        return self._proxy_endpoint

    @property
    def application_name(self) -> str:
        """Canonical PostgreSQL ``application_name`` for this worker."""
        return self._id.application_name

    def bind_tx_sql(self) -> str:
        """Return transaction-local SQL binding ``application_name`` to this worker."""
        return f"SELECT set_config('application_name', '{self.application_name}', true)"

    def bind_session_sql(self) -> str:
        """Return session-scoped SQL binding ``application_name`` to this worker."""
        return f"SELECT set_config('application_name', '{self.application_name}', false)"

    def virtual_clock_search_path_sql(self) -> str:
        """Return ``SET search_path`` SQL routing ``NOW()`` and ``clock_timestamp()`` to ``pgsim_clock``.

        Note: SQL-standard ``CURRENT_TIMESTAMP`` binds directly to ``pg_catalog.now()`` in
        PostgreSQL's grammar and is unaffected by ``search_path``.
        """
        return VIRTUAL_CLOCK_SEARCH_PATH_SQL

    @property
    def url(self) -> str:
        """Pre-rewritten proxy connection URL targeting this worker's ``application_name``."""
        if self._proxy_url is None:
            raise ValueError("Worker has no proxy_url configured")
        if self._proxy_endpoint is None:
            raise ValueError("Worker has no proxy endpoint configured")
        return self._proxy_url.with_target(self._proxy_endpoint, self.application_name).to_url()

    def connection_url(self, base_url: PostgresEndpoint | str) -> str:
        """Rewrite ``base_url`` to route through the proxy with this worker's ``application_name``."""
        if self._proxy_endpoint is None:
            raise ValueError("Worker has no proxy endpoint configured")
        return (
            PostgresEndpoint.coerce(base_url)
            .with_target(self._proxy_endpoint, self.application_name)
            .to_url()
        )


class Worker(_BaseWorker):
    """Synchronous handle representing one logical worker registered with a ``pgsim`` broker."""

    def __init__(
        self,
        worker_id: WorkerId | int,
        rpc: ControlRpcClient,
        *,
        proxy_endpoint: HostPort | None = None,
        proxy_addr: HostPort | str | None = None,
        proxy_host: str | None = None,
        proxy_port: int | None = None,
        proxy_url: PostgresEndpoint | str | None = None,
    ) -> None:
        super().__init__(
            worker_id,
            proxy_endpoint=proxy_endpoint,
            proxy_addr=proxy_addr,
            proxy_host=proxy_host,
            proxy_port=proxy_port,
            proxy_url=proxy_url,
        )
        self._rpc = rpc

    def register(self) -> None:
        """Register this worker with the broker."""
        self._rpc.register(self._id)

    def checkpoint(self, label: CheckpointLabel | str) -> None:
        """Record a validated non-secret developer checkpoint for this worker."""
        self._rpc.checkpoint(self._id, label)

    def external_step(self, label: EffectLabel | str) -> ExternalFault | None:
        """Schedule a cross-service external side-effect step for this worker and ``label``."""
        return self._rpc.external_step(self._id, label)

    def parked(self) -> None:
        """Mark this worker temporarily parked outside the database."""
        self._rpc.parked(self._id)

    def unparked(self) -> None:
        """Mark this worker runnable again."""
        self._rpc.unparked(self._id)

    def done(self) -> None:
        """Mark this worker finished, releasing any locks it held."""
        self._rpc.done(self._id)

    def clock_now(self) -> int:
        """Return the current virtual UTC timestamp in microseconds since the Unix epoch."""
        return self._rpc.clock_now()

    def advance_clock(self, delta_us: int) -> int:
        """Advance the virtual clock by ``delta_us`` microseconds and return ``now_us``."""
        return self._rpc.advance_clock(delta_us, worker_id=self._id)

    def any_range(self, start: int, stop: int) -> int:
        """Return a deterministic integer in the half-open range ``[start, stop)``."""
        checked_start, domain = ChoiceDomain.from_range(start, stop)
        offset = self._rpc.choose(self._id, domain)
        return checked_start + offset

    def any_choice(self, options: Sequence[T]) -> T:
        """Return a deterministic element from a non-empty sequence ``options``."""
        domain = _prepare_choice_domain(options)
        index = self._rpc.choose(self._id, domain)
        return options[index]


class AsyncWorker(_BaseWorker):
    """Asynchronous handle representing one logical worker registered with a ``pgsim`` broker."""

    def __init__(
        self,
        worker_id: WorkerId | int,
        rpc: AsyncControlRpcClient,
        *,
        proxy_endpoint: HostPort | None = None,
        proxy_addr: HostPort | str | None = None,
        proxy_host: str | None = None,
        proxy_port: int | None = None,
        proxy_url: PostgresEndpoint | str | None = None,
    ) -> None:
        super().__init__(
            worker_id,
            proxy_endpoint=proxy_endpoint,
            proxy_addr=proxy_addr,
            proxy_host=proxy_host,
            proxy_port=proxy_port,
            proxy_url=proxy_url,
        )
        self._rpc = rpc

    async def register(self) -> None:
        """Register this worker with the broker."""
        await self._rpc.register(self._id)

    async def checkpoint(self, label: CheckpointLabel | str) -> None:
        """Record a validated non-secret developer checkpoint for this worker."""
        await self._rpc.checkpoint(self._id, label)

    async def external_step(self, label: EffectLabel | str) -> ExternalFault | None:
        """Schedule a cross-service external side-effect step for this worker and ``label``."""
        return await self._rpc.external_step(self._id, label)

    async def parked(self) -> None:
        """Mark this worker temporarily parked outside the database."""
        await self._rpc.parked(self._id)

    async def unparked(self) -> None:
        """Mark this worker runnable again."""
        await self._rpc.unparked(self._id)

    async def done(self) -> None:
        """Mark this worker finished, releasing any locks it held."""
        await self._rpc.done(self._id)

    async def clock_now(self) -> int:
        """Return the current virtual UTC timestamp in microseconds since the Unix epoch."""
        return await self._rpc.clock_now()

    async def advance_clock(self, delta_us: int) -> int:
        """Advance the virtual clock by ``delta_us`` microseconds and return ``now_us``."""
        return await self._rpc.advance_clock(delta_us, worker_id=self._id)

    async def any_range(self, start: int, stop: int) -> int:
        """Return a deterministic integer in the half-open range ``[start, stop)``."""
        checked_start, domain = ChoiceDomain.from_range(start, stop)
        offset = await self._rpc.choose(self._id, domain)
        return checked_start + offset

    async def any_choice(self, options: Sequence[T]) -> T:
        """Return a deterministic element from a non-empty sequence ``options``."""
        domain = _prepare_choice_domain(options)
        index = await self._rpc.choose(self._id, domain)
        return options[index]
