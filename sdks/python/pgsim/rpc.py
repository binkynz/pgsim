"""NDJSON TCP Control RPC clients matching ``crates/pgsim-proxy/src/rpc.rs``."""

from __future__ import annotations

import asyncio
import socket
import threading
from dataclasses import dataclass
from types import TracebackType
from typing import IO

from ._protocol import (
    AdvanceClockRequest,
    CheckpointRequest,
    ChooseRequest,
    ClockNowRequest,
    DEFAULT_CLOSE_TIMEOUT_SECONDS,
    DEFAULT_MAX_LINE_BYTES,
    DEFAULT_RPC_TIMEOUT_SECONDS,
    DoneRequest,
    ExternalStepRequest,
    HelloRequest,
    HelloResponse,
    PROTOCOL_VERSION,
    ParkedRequest,
    RegisterRequest,
    RpcRequest,
    RpcResponse,
    SDK_VERSION,
    ShutdownRequest,
    StatusRequest,
    StatusResponse,
    UnparkedRequest,
    _set_tcp_nodelay,
    _validate_max_line_bytes,
    _validate_timeout,
    decode_response_line,
    encode_request_line,
    expect_choice,
    expect_clock,
    expect_external_step,
    expect_hello,
    expect_ok,
    expect_status,
)
from .errors import ControlRpcError, ProtocolMismatchError
from .types import (
    CheckpointLabel,
    ChoiceDomain,
    EffectLabel,
    ExternalFault,
    HostPort,
    MAX_CHECKPOINT_LABEL_BYTES,
    MAX_EFFECT_LABEL_BYTES,
    MAX_WORKER_ID,
    WorkerId,
)

__all__ = [
    "AsyncControlRpcClient",
    "ControlRpcClient",
    "ControlRpcError",
    "DEFAULT_CLOSE_TIMEOUT_SECONDS",
    "DEFAULT_MAX_LINE_BYTES",
    "DEFAULT_RPC_TIMEOUT_SECONDS",
    "HelloResponse",
    "MAX_CHECKPOINT_LABEL_BYTES",
    "MAX_EFFECT_LABEL_BYTES",
    "MAX_WORKER_ID",
    "PROTOCOL_VERSION",
    "ProtocolMismatchError",
    "SDK_VERSION",
    "StatusResponse",
    "validate_checkpoint_label",
    "validate_effect_label",
]


def validate_checkpoint_label(label: str) -> str:
    """Validate that ``label`` is non-empty, <= 128 UTF-8 bytes, and has no ASCII control chars."""
    return CheckpointLabel.parse(label).value


def validate_effect_label(label: str) -> str:
    """Validate that ``label`` is non-empty, <= 128 UTF-8 bytes, and has no ASCII control chars."""
    return EffectLabel.parse(label).value


@dataclass(frozen=True, slots=True)
class _SyncConn:
    sock: socket.socket
    reader: IO[bytes]


@dataclass(frozen=True, slots=True)
class _AsyncConn:
    reader: asyncio.StreamReader
    writer: asyncio.StreamWriter


class ControlRpcClient:
    """Synchronous line-delimited JSON client for the ``pgsim`` Control RPC server."""

    def __init__(
        self,
        host: str,
        port: int,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
        connect_timeout: float | None = None,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> None:
        self._endpoint = HostPort(host=host, port=port)
        self._timeout = _validate_timeout(timeout, "timeout")
        self._connect_timeout = (
            self._timeout
            if connect_timeout is None
            else _validate_timeout(connect_timeout, "connect_timeout")
        )
        self._max_line_bytes = _validate_max_line_bytes(max_line_bytes)
        self._lock = threading.RLock()
        self._conn_lock = threading.Lock()
        self._conn: _SyncConn | None = None
        self._connect()

    @classmethod
    def from_addr(
        cls,
        addr: HostPort | str,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
        connect_timeout: float | None = None,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> ControlRpcClient:
        """Connect using a :class:`HostPort`, ``host:port``, or ``[ipv6]:port`` address."""
        endpoint = HostPort.coerce(addr)
        return cls(
            endpoint.host,
            endpoint.port,
            timeout=timeout,
            connect_timeout=connect_timeout,
            max_line_bytes=max_line_bytes,
        )

    def _connect(self) -> None:
        sock = socket.create_connection(
            (self._endpoint.host, self._endpoint.port),
            timeout=self._connect_timeout,
        )
        sock.settimeout(self._timeout)
        _set_tcp_nodelay(sock)
        with self._conn_lock:
            self._conn = _SyncConn(sock=sock, reader=sock.makefile("rb"))

    def __enter__(self) -> ControlRpcClient:
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self.close()

    def close(self) -> None:
        """Close the underlying TCP socket and buffered reader."""
        with self._lock:
            self._close_locked()

    def _abort(self) -> None:
        """Interrupt any in-flight I/O without waiting for the RPC serialization lock."""
        with self._conn_lock:
            conn = self._conn
        if conn is None:
            return
        try:
            conn.sock.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass
        try:
            conn.sock.close()
        except OSError:
            pass

    def _close_locked(self) -> None:
        with self._conn_lock:
            conn = self._conn
            self._conn = None
        if conn is None:
            return
        try:
            conn.reader.close()
        except OSError:
            pass
        try:
            conn.sock.close()
        except OSError:
            pass

    def set_timeout(self, timeout: float) -> None:
        """Update the per-RPC socket timeout in seconds."""
        validated = _validate_timeout(timeout, "timeout")
        with self._lock:
            self._timeout = validated
            if self._conn is not None:
                self._conn.sock.settimeout(validated)

    def send(self, request: RpcRequest, *, timeout: float | None = None) -> RpcResponse:
        """Send one typed request line and return the decoded :data:`RpcResponse`."""
        encoded = encode_request_line(request)
        effective_timeout = (
            None if timeout is None else _validate_timeout(timeout, "timeout")
        )
        with self._lock:
            conn = self._conn
            if conn is None:
                raise ControlRpcError("control RPC client is closed")

            prev_timeout = self._timeout
            if effective_timeout is not None:
                conn.sock.settimeout(effective_timeout)

            try:
                conn.sock.sendall(encoded)
                raw = conn.reader.readline(self._max_line_bytes + 2)
            except OSError as exc:
                self._close_locked()
                raise ControlRpcError(f"control RPC transport error: {exc}") from exc
            finally:
                if effective_timeout is not None and self._conn is conn:
                    conn.sock.settimeout(prev_timeout)

            try:
                return decode_response_line(raw, self._max_line_bytes)
            except ControlRpcError:
                self._close_locked()
                raise

    def hello(
        self,
        *,
        sdk: str | None = "python",
        sdk_version: str | None = SDK_VERSION,
        protocol_version: int = PROTOCOL_VERSION,
    ) -> HelloResponse:
        """Negotiate Control RPC protocol version and discover server capabilities."""
        resp = self.send(
            HelloRequest(
                protocol_version=protocol_version,
                sdk=sdk,
                sdk_version=sdk_version,
            )
        )
        return expect_hello(resp, expected_version=protocol_version)

    def register(self, worker_id: WorkerId | int) -> None:
        """Register a logical worker with the broker."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(self.send(RegisterRequest(worker=wid)), "register")

    def checkpoint(self, worker_id: WorkerId | int, label: CheckpointLabel | str) -> None:
        """Record a validated non-secret developer checkpoint for ``worker_id``."""
        wid = WorkerId.coerce(worker_id)
        validated = CheckpointLabel.coerce(label)
        expect_ok(self.send(CheckpointRequest(worker=wid, label=validated)), "checkpoint")

    def external_step(
        self, worker_id: WorkerId | int, label: EffectLabel | str
    ) -> ExternalFault | None:
        """Schedule a cross-service external side-effect step for ``(worker_id, label)``."""
        wid = WorkerId.coerce(worker_id)
        validated = EffectLabel.coerce(label)
        return expect_external_step(
            self.send(ExternalStepRequest(worker=wid, label=validated))
        )

    def parked(self, worker_id: WorkerId | int) -> None:
        """Mark a worker temporarily parked outside the database."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(self.send(ParkedRequest(worker=wid)), "parked")

    def unparked(self, worker_id: WorkerId | int) -> None:
        """Mark a previously parked worker runnable again."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(self.send(UnparkedRequest(worker=wid)), "unparked")

    def done(self, worker_id: WorkerId | int) -> None:
        """Mark a worker finished, releasing any locks it held."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(self.send(DoneRequest(worker=wid)), "done")

    def choose(self, worker_id: WorkerId | int, domain_len: ChoiceDomain | int) -> int:
        """Request a deterministic choice in ``0..domain_len`` for ``worker_id``."""
        wid = WorkerId.coerce(worker_id)
        domain = ChoiceDomain.coerce(domain_len)
        resp = self.send(ChooseRequest(worker=wid, domain_len=domain))
        return expect_choice(resp, domain)

    def status(self) -> StatusResponse:
        """Query current worker states and completed-step counter."""
        return expect_status(self.send(StatusRequest()))

    def clock_now(self) -> int:
        """Query the current virtual UTC timestamp in microseconds since the Unix epoch."""
        return expect_clock(self.send(ClockNowRequest()))

    def advance_clock(
        self,
        delta_us: int,
        *,
        worker_id: WorkerId | int | None = None,
    ) -> int:
        """Advance the virtual clock by ``delta_us`` microseconds and return ``now_us``."""
        wid = WorkerId.coerce(worker_id) if worker_id is not None else None
        return expect_clock(
            self.send(AdvanceClockRequest(delta_us=delta_us, worker=wid))
        )

    def shutdown(self, *, timeout: float | None = None) -> None:
        """Request graceful proxy and Control RPC server shutdown."""
        expect_ok(self.send(ShutdownRequest(), timeout=timeout), "shutdown")


class AsyncControlRpcClient:
    """Asynchronous ``asyncio`` NDJSON client for the ``pgsim`` Control RPC server."""

    def __init__(
        self,
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> None:
        self._timeout = _validate_timeout(timeout, "timeout")
        self._max_line_bytes = _validate_max_line_bytes(max_line_bytes)
        self._conn: _AsyncConn | None = _AsyncConn(reader=reader, writer=writer)
        self._lock = asyncio.Lock()

    @classmethod
    async def connect(
        cls,
        host: str,
        port: int,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
        connect_timeout: float | None = None,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> AsyncControlRpcClient:
        """Connect asynchronously to a Control RPC server at ``host:port``."""
        endpoint = HostPort(host=host, port=port)
        validated_timeout = _validate_timeout(timeout, "timeout")
        effective_connect = (
            validated_timeout
            if connect_timeout is None
            else _validate_timeout(connect_timeout, "connect_timeout")
        )
        limit = _validate_max_line_bytes(max_line_bytes)
        try:
            reader, writer = await asyncio.wait_for(
                asyncio.open_connection(endpoint.host, endpoint.port, limit=limit + 2),
                timeout=effective_connect,
            )
        except (OSError, asyncio.TimeoutError) as exc:
            raise ControlRpcError(f"control RPC connect failed: {exc}") from exc

        sock = writer.get_extra_info("socket")
        if isinstance(sock, socket.socket):
            _set_tcp_nodelay(sock)
        return cls(
            reader,
            writer,
            timeout=validated_timeout,
            max_line_bytes=limit,
        )

    @classmethod
    async def from_addr(
        cls,
        addr: HostPort | str,
        *,
        timeout: float = DEFAULT_RPC_TIMEOUT_SECONDS,
        connect_timeout: float | None = None,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> AsyncControlRpcClient:
        """Connect asynchronously using a :class:`HostPort`, ``host:port``, or ``[ipv6]:port``."""
        endpoint = HostPort.coerce(addr)
        return await cls.connect(
            endpoint.host,
            endpoint.port,
            timeout=timeout,
            connect_timeout=connect_timeout,
            max_line_bytes=max_line_bytes,
        )

    async def __aenter__(self) -> AsyncControlRpcClient:
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        await self.close()

    async def _close_locked(self, *, close_timeout: float = DEFAULT_CLOSE_TIMEOUT_SECONDS) -> None:
        conn = self._conn
        self._conn = None
        if conn is None:
            return
        conn.writer.close()
        try:
            await asyncio.wait_for(conn.writer.wait_closed(), timeout=close_timeout)
        except (OSError, asyncio.TimeoutError, asyncio.CancelledError):
            transport = conn.writer.transport
            if transport is not None:
                transport.abort()

    def _abort(self) -> None:
        """Immediately close/abort the underlying stream without waiting for the send lock."""
        conn = self._conn
        self._conn = None
        if conn is None:
            return
        conn.writer.close()
        transport = conn.writer.transport
        if transport is not None:
            transport.abort()

    async def close(self, *, close_timeout: float = DEFAULT_CLOSE_TIMEOUT_SECONDS) -> None:
        """Close the underlying async stream writer, aborting if ``close_timeout`` expires."""
        bounded = _validate_timeout(close_timeout, "close_timeout")
        async with self._lock:
            await self._close_locked(close_timeout=bounded)

    async def send(
        self,
        request: RpcRequest,
        *,
        timeout: float | None = None,
    ) -> RpcResponse:
        """Send one typed request line and await its decoded :data:`RpcResponse`."""
        encoded = encode_request_line(request)
        effective_timeout = (
            self._timeout if timeout is None else _validate_timeout(timeout, "timeout")
        )
        async with self._lock:
            conn = self._conn
            if conn is None:
                raise ControlRpcError("control RPC client is closed")

            try:
                conn.writer.write(encoded)
                await asyncio.wait_for(conn.writer.drain(), timeout=effective_timeout)
                raw = await asyncio.wait_for(conn.reader.readline(), timeout=effective_timeout)
            except (OSError, asyncio.TimeoutError, asyncio.LimitOverrunError, ValueError) as exc:
                await self._close_locked()
                raise ControlRpcError(f"control RPC transport error: {exc}") from exc
            except BaseException:
                await self._close_locked()
                raise

            try:
                return decode_response_line(raw, self._max_line_bytes)
            except ControlRpcError:
                await self._close_locked()
                raise

    async def hello(
        self,
        *,
        sdk: str | None = "python",
        sdk_version: str | None = SDK_VERSION,
        protocol_version: int = PROTOCOL_VERSION,
    ) -> HelloResponse:
        """Negotiate Control RPC protocol version and discover server capabilities."""
        resp = await self.send(
            HelloRequest(
                protocol_version=protocol_version,
                sdk=sdk,
                sdk_version=sdk_version,
            )
        )
        return expect_hello(resp, expected_version=protocol_version)

    async def register(self, worker_id: WorkerId | int) -> None:
        """Register a logical worker with the broker."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(await self.send(RegisterRequest(worker=wid)), "register")

    async def checkpoint(self, worker_id: WorkerId | int, label: CheckpointLabel | str) -> None:
        """Record a validated non-secret developer checkpoint for ``worker_id``."""
        wid = WorkerId.coerce(worker_id)
        validated = CheckpointLabel.coerce(label)
        expect_ok(
            await self.send(CheckpointRequest(worker=wid, label=validated)),
            "checkpoint",
        )

    async def external_step(
        self, worker_id: WorkerId | int, label: EffectLabel | str
    ) -> ExternalFault | None:
        """Schedule a cross-service external side-effect step for ``(worker_id, label)``."""
        wid = WorkerId.coerce(worker_id)
        validated = EffectLabel.coerce(label)
        return expect_external_step(
            await self.send(ExternalStepRequest(worker=wid, label=validated))
        )

    async def parked(self, worker_id: WorkerId | int) -> None:
        """Mark a worker temporarily parked outside the database."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(await self.send(ParkedRequest(worker=wid)), "parked")

    async def unparked(self, worker_id: WorkerId | int) -> None:
        """Mark a previously parked worker runnable again."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(await self.send(UnparkedRequest(worker=wid)), "unparked")

    async def done(self, worker_id: WorkerId | int) -> None:
        """Mark a worker finished, releasing any locks it held."""
        wid = WorkerId.coerce(worker_id)
        expect_ok(await self.send(DoneRequest(worker=wid)), "done")

    async def choose(self, worker_id: WorkerId | int, domain_len: ChoiceDomain | int) -> int:
        """Request a deterministic choice in ``0..domain_len`` for ``worker_id``."""
        wid = WorkerId.coerce(worker_id)
        domain = ChoiceDomain.coerce(domain_len)
        resp = await self.send(ChooseRequest(worker=wid, domain_len=domain))
        return expect_choice(resp, domain)

    async def status(self) -> StatusResponse:
        """Query current worker states and completed-step counter."""
        return expect_status(await self.send(StatusRequest()))

    async def clock_now(self) -> int:
        """Query the current virtual UTC timestamp in microseconds since the Unix epoch."""
        return expect_clock(await self.send(ClockNowRequest()))

    async def advance_clock(
        self,
        delta_us: int,
        *,
        worker_id: WorkerId | int | None = None,
    ) -> int:
        """Advance the virtual clock by ``delta_us`` microseconds and return ``now_us``."""
        wid = WorkerId.coerce(worker_id) if worker_id is not None else None
        return expect_clock(
            await self.send(AdvanceClockRequest(delta_us=delta_us, worker=wid))
        )

    async def shutdown(self, *, timeout: float | None = None) -> None:
        """Request graceful proxy and Control RPC server shutdown."""
        expect_ok(await self.send(ShutdownRequest(), timeout=timeout), "shutdown")
