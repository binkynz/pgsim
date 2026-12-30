"""Sans-IO closed ADTs, NDJSON codecs, and shared helpers for the ``pgsim`` Python SDK."""

from __future__ import annotations

import json
import math
import os
import socket
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, TypeAlias

from .binary import resolve_binary
from .errors import (
    ControlRpcError,
    ProtocolMismatchError,
    SidecarProtocolError,
)
from .types import (
    CheckpointLabel,
    ChoiceDomain,
    HostPort,
    MAX_WORKER_ID,
    PostgresEndpoint,
    WorkerId,
)

PROTOCOL_VERSION: Final[int] = 1
SDK_VERSION: Final[str] = "0.1.0-dev"
CLI_SCHEMA_VERSION: Final[int] = 1
DEFAULT_RPC_TIMEOUT_SECONDS: Final[float] = 30.0
DEFAULT_CLOSE_TIMEOUT_SECONDS: Final[float] = 1.0
DEFAULT_MIN_CLOSE_RPC_TIMEOUT_SECONDS: Final[float] = 0.1
DEFAULT_MAX_LINE_BYTES: Final[int] = 16 * 1024 * 1024
DEFAULT_STARTUP_TIMEOUT_SECONDS: Final[float] = 15.0
DEFAULT_SHUTDOWN_TIMEOUT_SECONDS: Final[float] = 5.0
DEFAULT_TERMINATE_GRACE_SECONDS: Final[float] = 2.0
DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS: Final[float] = 2.0
MAX_STDERR_TAIL_BYTES: Final[int] = 8 * 1024

WorkerState: TypeAlias = Literal[
    "runnable",
    "in_flight",
    "blocked",
    "parked",
    "terminating",
    "done",
]
_VALID_WORKER_STATES: Final[frozenset[str]] = frozenset(
    {"runnable", "in_flight", "blocked", "parked", "terminating", "done"}
)

FaultPolicy: TypeAlias = Literal["strict", "permissive"]
DivergenceMode: TypeAlias = Literal["strict", "fallback"]
_VALID_FAULT_POLICIES: Final[frozenset[str]] = frozenset({"strict", "permissive"})
_VALID_DIVERGENCE_MODES: Final[frozenset[str]] = frozenset({"strict", "fallback"})

_OK_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status"})
_HELLO_RESPONSE_KEYS: Final[frozenset[str]] = frozenset(
    {"status", "protocol_version", "pgsim_version", "capabilities"}
)
_CHOICE_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "value"})
_STATUS_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "workers", "step"})
_ERROR_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "message"})

_READY_EVENT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "event",
        "protocol_version",
        "pgsim_version",
        "proxy_listen",
        "rpc_listen",
    }
)
_COMPLETED_EVENT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "schema_version",
        "event",
        "trace",
        "observed_sites",
        "faults_fired",
        "deadlocks",
        "choices",
        "coverage_features",
        "duration_ms",
    }
)
_ERROR_EVENT_KEYS: Final[frozenset[str]] = frozenset({"schema_version", "event", "error"})
_ERROR_DETAIL_KEYS: Final[frozenset[str]] = frozenset({"code", "message"})

JsonPrimitive: TypeAlias = str | int | float | bool | None
JsonValue: TypeAlias = (
    JsonPrimitive | Mapping[str, "JsonValue"] | tuple["JsonValue", ...]
)

__all__ = [
    "CLI_SCHEMA_VERSION",
    "CheckpointRequest",
    "ChooseRequest",
    "ChoiceResponse",
    "CompletedEvent",
    "DEFAULT_CLOSE_TIMEOUT_SECONDS",
    "DEFAULT_MAX_LINE_BYTES",
    "DEFAULT_MIN_CLOSE_RPC_TIMEOUT_SECONDS",
    "DEFAULT_RPC_TIMEOUT_SECONDS",
    "DEFAULT_SHUTDOWN_TIMEOUT_SECONDS",
    "DEFAULT_STARTUP_TIMEOUT_SECONDS",
    "DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS",
    "DEFAULT_TERMINATE_GRACE_SECONDS",
    "DivergenceMode",
    "DoneRequest",
    "ErrorEvent",
    "ErrorResponse",
    "FaultPolicy",
    "HelloRequest",
    "HelloResponse",
    "JsonPrimitive",
    "JsonValue",
    "MAX_STDERR_TAIL_BYTES",
    "OkResponse",
    "PROTOCOL_VERSION",
    "ParkedRequest",
    "ReadyEvent",
    "RegisterRequest",
    "RpcRequest",
    "RpcResponse",
    "SDK_VERSION",
    "ShutdownRequest",
    "SidecarConfig",
    "SidecarEvent",
    "StatusRequest",
    "StatusResponse",
    "UnparkedRequest",
    "WorkerState",
    "_TailBuffer",
    "_set_tcp_nodelay",
    "_validate_max_line_bytes",
    "_validate_timeout",
    "decode_response_line",
    "encode_request_line",
    "expect_choice",
    "expect_hello",
    "expect_ok",
    "expect_status",
    "parse_sidecar_event_line",
]


def _validate_timeout(value: float, name: str = "timeout") -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a positive number, got {value!r}")
    as_float = float(value)
    if not math.isfinite(as_float) or as_float <= 0:
        raise ValueError(f"{name} must be > 0 and finite, got {value!r}")
    return as_float


def _validate_max_line_bytes(value: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"max_line_bytes must be an integer >= 1, got {value!r}")
    if value < 1:
        raise ValueError(f"max_line_bytes must be >= 1, got {value}")
    return value


def _set_tcp_nodelay(sock: socket.socket) -> None:
    try:
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except OSError:
        pass


def _is_non_bool_int(raw: object) -> bool:
    return isinstance(raw, int) and not isinstance(raw, bool)


def _is_canonical_decimal_key(key: str) -> bool:
    return key == "0" or (
        bool(key) and key.isascii() and key.isdigit() and not key.startswith("0")
    )


def _check_allowed_rpc_keys(
    obj: dict[str, object],
    allowed: frozenset[str],
    variant: str,
) -> None:
    extra = obj.keys() - allowed
    if extra:
        first = sorted(extra)[0]
        raise ControlRpcError(
            f"unexpected field {first!r} in {variant!r} control RPC response"
        )


def _check_allowed_event_keys(
    obj: dict[str, object],
    allowed: frozenset[str],
    variant: str,
) -> None:
    extra = obj.keys() - allowed
    if extra:
        first = sorted(extra)[0]
        raise SidecarProtocolError(f"unexpected field {first!r} in {variant!r} event")


def _strip_single_line_ending(raw: bytes) -> tuple[bytes, bool]:
    if raw.endswith(b"\r\n"):
        return raw[:-2], True
    if raw.endswith(b"\n"):
        return raw[:-1], True
    return raw, False


def _freeze_json_value(raw: object) -> JsonValue:
    if raw is None or isinstance(raw, (bool, int, float, str)):
        return raw
    if isinstance(raw, list):
        return tuple(_freeze_json_value(item) for item in raw)
    if isinstance(raw, dict):
        frozen: dict[str, JsonValue] = {}
        for key, value in raw.items():
            if not isinstance(key, str):
                raise ValueError(f"JSON object key must be str, got {type(key).__name__}")
            frozen[key] = _freeze_json_value(value)
        return MappingProxyType(frozen)
    raise ValueError(f"unsupported JSON value type: {type(raw).__name__}")


def _freeze_json_input_value(raw: object) -> JsonValue:
    if raw is None or isinstance(raw, (bool, int, float, str)):
        return raw
    if isinstance(raw, (list, tuple)):
        return tuple(_freeze_json_input_value(item) for item in raw)
    if isinstance(raw, Mapping):
        frozen: dict[str, JsonValue] = {}
        for key, value in raw.items():
            if not isinstance(key, str):
                raise ValueError(f"JSON object key must be str, got {type(key).__name__}")
            frozen[key] = _freeze_json_input_value(value)
        return MappingProxyType(frozen)
    raise ValueError(f"unsupported JSON value type: {type(raw).__name__}")


def _freeze_json_object_input(raw: object, context: str) -> Mapping[str, JsonValue]:
    if not isinstance(raw, Mapping):
        raise ValueError(f"expected mapping for {context}, got {type(raw).__name__}")
    frozen = _freeze_json_input_value(raw)
    if not isinstance(frozen, Mapping):
        raise ValueError(f"expected mapping for {context}")
    return frozen


def _freeze_json_object_seq_input(raw: object, context: str) -> tuple[Mapping[str, JsonValue], ...]:
    if not isinstance(raw, (list, tuple)):
        raise ValueError(f"expected sequence for {context}, got {type(raw).__name__}")
    return tuple(_freeze_json_object_input(item, f"{context}[]") for item in raw)


def _freeze_json_object(raw: object, context: str) -> Mapping[str, JsonValue]:
    if not isinstance(raw, dict):
        raise SidecarProtocolError(f"expected JSON object for {context}, got {type(raw).__name__}")
    try:
        frozen = _freeze_json_value(raw)
    except ValueError as exc:
        raise SidecarProtocolError(f"invalid JSON object for {context}: {exc}") from exc
    if not isinstance(frozen, Mapping):
        raise SidecarProtocolError(f"expected JSON object for {context}")
    return frozen


def _freeze_json_object_tuple(raw: object, context: str) -> tuple[Mapping[str, JsonValue], ...]:
    if not isinstance(raw, list):
        raise SidecarProtocolError(f"expected JSON array for {context}, got {type(raw).__name__}")
    return tuple(_freeze_json_object(item, f"{context}[]") for item in raw)


def _parse_deadlocks(raw: object) -> tuple[tuple[WorkerId, ...], ...]:
    if not isinstance(raw, list):
        raise SidecarProtocolError(f"expected JSON array for deadlocks, got {type(raw).__name__}")
    cycles: list[tuple[WorkerId, ...]] = []
    for cycle in raw:
        if not isinstance(cycle, list) or len(cycle) == 0:
            raise SidecarProtocolError("deadlocks entries must be non-empty arrays of worker IDs")
        parsed_cycle: list[WorkerId] = []
        for entry in cycle:
            if not _is_non_bool_int(entry):
                raise SidecarProtocolError(f"invalid worker ID in deadlocks: {entry!r}")
            try:
                parsed_cycle.append(WorkerId.parse(entry))
            except ValueError as exc:
                raise SidecarProtocolError(f"invalid worker ID in deadlocks: {exc}") from exc
        cycles.append(tuple(parsed_cycle))
    return tuple(cycles)


def _require_non_negative_int(raw: object, field: str, context: str) -> int:
    if not _is_non_bool_int(raw) or not isinstance(raw, int) or raw < 0:
        raise SidecarProtocolError(
            f"invalid {field} in {context}: expected non-negative integer, got {raw!r}"
        )
    return raw


class _TailBuffer:
    """Bounded trailing byte buffer keeping only the most recent ``max_bytes`` bytes."""

    __slots__ = ("_buf", "_max_bytes")

    def __init__(self, max_bytes: int = MAX_STDERR_TAIL_BYTES) -> None:
        if isinstance(max_bytes, bool) or not isinstance(max_bytes, int) or max_bytes < 1:
            raise ValueError(f"max_bytes must be an integer >= 1, got {max_bytes!r}")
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


# ---------------------------------------------------------------------------
# Control RPC Requests & Responses
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class HelloRequest:
    """Protocol version negotiation request."""

    protocol_version: int = PROTOCOL_VERSION
    sdk: str | None = "python"
    sdk_version: str | None = SDK_VERSION

    def __post_init__(self) -> None:
        if not _is_non_bool_int(self.protocol_version) or self.protocol_version < 0:
            raise ValueError(
                f"protocol_version must be a non-negative integer, got {self.protocol_version!r}"
            )
        if self.protocol_version > MAX_WORKER_ID:
            raise ValueError(
                f"protocol_version must be in 0..={MAX_WORKER_ID}, got {self.protocol_version}"
            )
        if self.sdk is not None and not isinstance(self.sdk, str):
            raise ValueError(f"sdk must be str or None, got {self.sdk!r}")
        if self.sdk_version is not None and not isinstance(self.sdk_version, str):
            raise ValueError(f"sdk_version must be str or None, got {self.sdk_version!r}")


@dataclass(frozen=True, slots=True)
class RegisterRequest:
    """Register a logical worker with the broker."""

    worker: WorkerId


@dataclass(frozen=True, slots=True)
class CheckpointRequest:
    """Record a validated non-secret checkpoint for ``worker``."""

    worker: WorkerId
    label: CheckpointLabel


@dataclass(frozen=True, slots=True)
class ParkedRequest:
    """Mark a worker temporarily parked outside the database."""

    worker: WorkerId


@dataclass(frozen=True, slots=True)
class UnparkedRequest:
    """Mark a previously parked worker runnable again."""

    worker: WorkerId


@dataclass(frozen=True, slots=True)
class DoneRequest:
    """Mark a worker finished, releasing any locks it held."""

    worker: WorkerId


@dataclass(frozen=True, slots=True)
class ChooseRequest:
    """Request a deterministic choice in ``0..domain_len.length``."""

    worker: WorkerId
    domain_len: ChoiceDomain


@dataclass(frozen=True, slots=True)
class StatusRequest:
    """Query current worker states and completed-step counter."""


@dataclass(frozen=True, slots=True)
class ShutdownRequest:
    """Request graceful proxy and Control RPC server shutdown."""


RpcRequest: TypeAlias = (
    HelloRequest
    | RegisterRequest
    | CheckpointRequest
    | ParkedRequest
    | UnparkedRequest
    | DoneRequest
    | ChooseRequest
    | StatusRequest
    | ShutdownRequest
)


@dataclass(frozen=True, slots=True)
class OkResponse:
    """Acknowledgement response (``{"status": "ok"}``)."""


@dataclass(frozen=True, slots=True)
class HelloResponse:
    """Negotiated protocol metadata returned by ``hello``."""

    protocol_version: int
    pgsim_version: str
    capabilities: tuple[str, ...]


@dataclass(frozen=True, slots=True)
class ChoiceResponse:
    """Deterministic choice index returned by ``choose``."""

    value: int


@dataclass(frozen=True, slots=True)
class StatusResponse:
    """Immutable snapshot returned by ``status``."""

    workers: Mapping[WorkerId, WorkerState]
    step: int

    def __post_init__(self) -> None:
        if not isinstance(self.workers, MappingProxyType):
            object.__setattr__(self, "workers", MappingProxyType(dict(self.workers)))
        if not _is_non_bool_int(self.step) or self.step < 0:
            raise ValueError(f"step must be a non-negative integer, got {self.step!r}")


@dataclass(frozen=True, slots=True)
class ErrorResponse:
    """Server error response (``{"status": "error", "message": ...}``)."""

    message: str


RpcResponse: TypeAlias = (
    OkResponse | HelloResponse | ChoiceResponse | StatusResponse | ErrorResponse
)


def encode_request_line(req: RpcRequest) -> bytes:
    """Serialize a typed :data:`RpcRequest` into a single compact NDJSON request line."""
    payload: dict[str, object]
    match req:
        case HelloRequest():
            payload = {
                "op": "hello",
                "protocol_version": req.protocol_version,
                "sdk": req.sdk,
                "sdk_version": req.sdk_version,
            }
        case RegisterRequest():
            payload = {"op": "register", "worker": req.worker.value}
        case CheckpointRequest():
            payload = {
                "op": "checkpoint",
                "worker": req.worker.value,
                "label": req.label.value,
            }
        case ParkedRequest():
            payload = {"op": "parked", "worker": req.worker.value}
        case UnparkedRequest():
            payload = {"op": "unparked", "worker": req.worker.value}
        case DoneRequest():
            payload = {"op": "done", "worker": req.worker.value}
        case ChooseRequest():
            payload = {
                "op": "choose",
                "worker": req.worker.value,
                "domain_len": req.domain_len.length,
            }
        case StatusRequest():
            payload = {"op": "status"}
        case ShutdownRequest():
            payload = {"op": "shutdown"}
        case _:
            raise TypeError(f"unsupported RPC request type: {type(req).__name__}")

    return (json.dumps(payload, separators=(",", ":")) + "\n").encode("utf-8")


def _parse_worker_state(raw: object, key: str) -> WorkerState:
    if not isinstance(raw, str) or raw not in _VALID_WORKER_STATES:
        raise ControlRpcError(f"invalid worker state for {key!r}: {raw!r}")
    # Narrowed by membership in _VALID_WORKER_STATES.
    if raw == "runnable":
        return "runnable"
    if raw == "in_flight":
        return "in_flight"
    if raw == "blocked":
        return "blocked"
    if raw == "parked":
        return "parked"
    if raw == "terminating":
        return "terminating"
    return "done"


def decode_response_line(raw: bytes, max_line_bytes: int) -> RpcResponse:
    """Decode one NDJSON Control RPC response line into a typed :data:`RpcResponse`."""
    limit = _validate_max_line_bytes(max_line_bytes)
    if not raw:
        raise ControlRpcError("unexpected EOF reading control RPC response")
    if len(raw) > limit and not raw.endswith(b"\n"):
        raise ControlRpcError(f"control RPC response line exceeded {limit} bytes")
    if len(raw) > limit + 1:
        raise ControlRpcError(f"control RPC response line exceeded {limit} bytes")

    try:
        decoded: object = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ControlRpcError(f"invalid control RPC JSON response: {exc}") from exc

    if not isinstance(decoded, dict):
        raise ControlRpcError("control RPC response must be a JSON object")

    status = decoded.get("status")
    if status == "ok":
        _check_allowed_rpc_keys(decoded, _OK_RESPONSE_KEYS, "ok")
        return OkResponse()

    if status == "hello":
        _check_allowed_rpc_keys(decoded, _HELLO_RESPONSE_KEYS, "hello")
        protocol_version = decoded.get("protocol_version")
        pgsim_version = decoded.get("pgsim_version")
        raw_caps = decoded.get("capabilities")
        if (
            not _is_non_bool_int(protocol_version)
            or not isinstance(protocol_version, int)
            or protocol_version < 0
            or protocol_version > MAX_WORKER_ID
        ):
            raise ControlRpcError(f"invalid protocol_version in hello response: {decoded!r}")
        if not isinstance(pgsim_version, str):
            raise ControlRpcError(f"invalid pgsim_version in hello response: {decoded!r}")
        if not isinstance(raw_caps, list) or not all(isinstance(c, str) for c in raw_caps):
            raise ControlRpcError(f"invalid capabilities in hello response: {decoded!r}")
        return HelloResponse(
            protocol_version=protocol_version,
            pgsim_version=pgsim_version,
            capabilities=tuple(raw_caps),
        )

    if status == "choice":
        _check_allowed_rpc_keys(decoded, _CHOICE_RESPONSE_KEYS, "choice")
        value = decoded.get("value")
        if not _is_non_bool_int(value) or not isinstance(value, int) or value < 0:
            raise ControlRpcError(f"invalid choice value in response: {decoded!r}")
        return ChoiceResponse(value=value)

    if status == "status":
        _check_allowed_rpc_keys(decoded, _STATUS_RESPONSE_KEYS, "status")
        raw_workers = decoded.get("workers")
        step = decoded.get("step")
        if not isinstance(raw_workers, dict):
            raise ControlRpcError(f"invalid workers map in status response: {decoded!r}")
        if not _is_non_bool_int(step) or not isinstance(step, int) or step < 0:
            raise ControlRpcError(f"invalid step counter in status response: {decoded!r}")
        workers: dict[WorkerId, WorkerState] = {}
        for key, state in raw_workers.items():
            if not isinstance(key, str) or not _is_canonical_decimal_key(key):
                raise ControlRpcError(f"invalid worker id key {key!r}")
            try:
                wid = WorkerId.parse(key)
            except ValueError as exc:
                raise ControlRpcError(f"invalid worker id key {key!r}: {exc}") from exc
            workers[wid] = _parse_worker_state(state, key)
        return StatusResponse(workers=MappingProxyType(workers), step=step)

    if status == "error":
        _check_allowed_rpc_keys(decoded, _ERROR_RESPONSE_KEYS, "error")
        message = decoded.get("message")
        if not isinstance(message, str):
            raise ControlRpcError(f"invalid error response message: {decoded!r}")
        return ErrorResponse(message=message)

    raise ControlRpcError(
        f"unexpected control RPC response status: {status!r}",
        status_code="unexpected_status",
    )


def expect_ok(resp: RpcResponse, op: str) -> None:
    """Validate that ``resp`` is an :class:`OkResponse`, raising on error or mismatch."""
    if isinstance(resp, OkResponse):
        return
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    raise ControlRpcError(
        f"expected 'ok' response for {op!r}, got {resp!r}",
        status_code="unexpected_status",
    )


def expect_hello(
    resp: RpcResponse,
    *,
    expected_version: int = PROTOCOL_VERSION,
) -> HelloResponse:
    """Validate ``resp`` is a :class:`HelloResponse` matching ``expected_version``."""
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    if not isinstance(resp, HelloResponse):
        raise ControlRpcError(
            f"expected 'hello' response, got {resp!r}",
            status_code="unexpected_status",
        )
    if resp.protocol_version != expected_version:
        raise ProtocolMismatchError(
            f"control RPC protocol_version mismatch: server={resp.protocol_version}, "
            f"expected={expected_version}",
            server_version=resp.protocol_version,
            expected_version=expected_version,
        )
    return resp


def expect_choice(resp: RpcResponse, domain: ChoiceDomain) -> int:
    """Validate ``resp`` is a :class:`ChoiceResponse` within ``0..domain.length``."""
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    if not isinstance(resp, ChoiceResponse):
        raise ControlRpcError(
            f"expected 'choice' response, got {resp!r}",
            status_code="unexpected_status",
        )
    if resp.value < 0 or resp.value >= domain.length:
        raise ControlRpcError(
            f"choice value {resp.value} out of bounds for domain_len={domain.length}"
        )
    return resp.value


def expect_status(resp: RpcResponse) -> StatusResponse:
    """Validate ``resp`` is a :class:`StatusResponse`."""
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    if not isinstance(resp, StatusResponse):
        raise ControlRpcError(
            f"expected 'status' response, got {resp!r}",
            status_code="unexpected_status",
        )
    return resp


# ---------------------------------------------------------------------------
# Sidecar Events & Configuration
# ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class ReadyEvent:
    """Typed NDJSON ``ready`` event emitted by ``pgsim proxy`` and ``pgsim replay``."""

    protocol_version: int
    pgsim_version: str
    proxy_endpoint: HostPort
    rpc_endpoint: HostPort

    @property
    def proxy_listen(self) -> str:
        """Formatted ``host:port`` authority of the PostgreSQL proxy listener."""
        return self.proxy_endpoint.format_authority()

    @property
    def rpc_listen(self) -> str:
        """Formatted ``host:port`` authority of the NDJSON Control RPC listener."""
        return self.rpc_endpoint.format_authority()


@dataclass(frozen=True, slots=True)
class CompletedEvent:
    """Immutable, strictly validated NDJSON ``completed`` event."""

    trace: Mapping[str, JsonValue]
    observed_sites: tuple[Mapping[str, JsonValue], ...]
    faults_fired: tuple[Mapping[str, JsonValue], ...]
    deadlocks: tuple[tuple[WorkerId, ...], ...]
    choices: tuple[Mapping[str, JsonValue], ...]
    coverage_features: int
    duration_ms: int

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "trace", _freeze_json_object_input(self.trace, "completed.trace")
        )
        object.__setattr__(
            self,
            "observed_sites",
            _freeze_json_object_seq_input(self.observed_sites, "completed.observed_sites"),
        )
        object.__setattr__(
            self,
            "faults_fired",
            _freeze_json_object_seq_input(self.faults_fired, "completed.faults_fired"),
        )
        object.__setattr__(
            self,
            "choices",
            _freeze_json_object_seq_input(self.choices, "completed.choices"),
        )
        if not isinstance(self.deadlocks, (list, tuple)):
            raise ValueError("completed.deadlocks must be a sequence of worker ID sequences")
        frozen_deadlocks: list[tuple[WorkerId, ...]] = []
        for cycle in self.deadlocks:
            if not isinstance(cycle, (list, tuple)) or len(cycle) == 0:
                raise ValueError(
                    "completed.deadlocks entries must be non-empty sequences of WorkerId"
                )
            frozen_cycle: list[WorkerId] = []
            for entry in cycle:
                if not isinstance(entry, WorkerId):
                    raise ValueError(f"deadlocks entry must be WorkerId, got {entry!r}")
                frozen_cycle.append(entry)
            frozen_deadlocks.append(tuple(frozen_cycle))
        object.__setattr__(self, "deadlocks", tuple(frozen_deadlocks))
        if not _is_non_bool_int(self.coverage_features) or self.coverage_features < 0:
            raise ValueError(
                f"coverage_features must be a non-negative integer, got {self.coverage_features!r}"
            )
        if not _is_non_bool_int(self.duration_ms) or self.duration_ms < 0:
            raise ValueError(
                f"duration_ms must be a non-negative integer, got {self.duration_ms!r}"
            )


@dataclass(frozen=True, slots=True)
class ErrorEvent:
    """Typed NDJSON ``error`` event emitted by ``pgsim proxy`` or ``pgsim replay``."""

    message: str
    code: str | None = None


SidecarEvent: TypeAlias = ReadyEvent | CompletedEvent | ErrorEvent


def _parse_ready_event(event: dict[str, object]) -> ReadyEvent:
    _check_allowed_event_keys(event, _READY_EVENT_KEYS, "ready")
    protocol_version = event.get("protocol_version")
    pgsim_version = event.get("pgsim_version")
    proxy_listen = event.get("proxy_listen")
    rpc_listen = event.get("rpc_listen")
    if (
        not _is_non_bool_int(protocol_version)
        or not isinstance(protocol_version, int)
        or protocol_version < 0
        or protocol_version > MAX_WORKER_ID
    ):
        raise SidecarProtocolError(
            f"malformed ready event (invalid protocol_version): {event!r}"
        )
    if protocol_version != PROTOCOL_VERSION:
        raise ProtocolMismatchError(
            f"pgsim proxy protocol_version mismatch: server={protocol_version}, "
            f"expected={PROTOCOL_VERSION}",
            server_version=protocol_version,
            expected_version=PROTOCOL_VERSION,
        )
    if not isinstance(pgsim_version, str):
        raise SidecarProtocolError(f"malformed ready event (missing pgsim_version): {event!r}")
    if not isinstance(proxy_listen, str) or not isinstance(rpc_listen, str):
        raise SidecarProtocolError(f"malformed ready event from pgsim proxy: {event!r}")
    try:
        proxy_endpoint = HostPort.parse(proxy_listen)
        rpc_endpoint = HostPort.parse(rpc_listen)
    except ValueError as exc:
        raise SidecarProtocolError(
            f"malformed listener address in ready event: {exc}"
        ) from exc
    return ReadyEvent(
        protocol_version=protocol_version,
        pgsim_version=pgsim_version,
        proxy_endpoint=proxy_endpoint,
        rpc_endpoint=rpc_endpoint,
    )


def _parse_completed_event(event: dict[str, object]) -> CompletedEvent:
    _check_allowed_event_keys(event, _COMPLETED_EVENT_KEYS, "completed")
    trace = _freeze_json_object(event.get("trace"), "completed.trace")
    observed_sites = _freeze_json_object_tuple(
        event.get("observed_sites"), "completed.observed_sites"
    )
    faults_fired = _freeze_json_object_tuple(
        event.get("faults_fired"), "completed.faults_fired"
    )
    deadlocks = _parse_deadlocks(event.get("deadlocks"))
    choices = _freeze_json_object_tuple(event.get("choices"), "completed.choices")
    coverage_features = _require_non_negative_int(
        event.get("coverage_features"), "coverage_features", "completed"
    )
    duration_ms = _require_non_negative_int(
        event.get("duration_ms"), "duration_ms", "completed"
    )
    return CompletedEvent(
        trace=trace,
        observed_sites=observed_sites,
        faults_fired=faults_fired,
        deadlocks=deadlocks,
        choices=choices,
        coverage_features=coverage_features,
        duration_ms=duration_ms,
    )


def _parse_error_event(event: dict[str, object]) -> ErrorEvent:
    _check_allowed_event_keys(event, _ERROR_EVENT_KEYS, "error")
    detail = event.get("error")
    if not isinstance(detail, dict):
        raise SidecarProtocolError(f"malformed error event (missing 'error' object): {event!r}")
    _check_allowed_event_keys(detail, _ERROR_DETAIL_KEYS, "error.error")
    code = detail.get("code")
    message = detail.get("message")
    if not isinstance(code, str) or not code:
        raise SidecarProtocolError(f"malformed error event (invalid error.code): {event!r}")
    if not isinstance(message, str):
        raise SidecarProtocolError(f"malformed error event (invalid error.message): {event!r}")
    return ErrorEvent(message=message, code=code)


def parse_sidecar_event_line(raw: bytes, max_line_bytes: int) -> SidecarEvent | None:
    """Parse one NDJSON stdout line from ``pgsim proxy`` / ``pgsim replay``.

    Returns ``None`` for blank lines or unrecognized future event kinds.
    Raises :class:`SidecarProtocolError` on oversized, malformed, or schema-invalid lines,
    and :class:`ProtocolMismatchError` when a ``ready`` event advertises an incompatible
    ``protocol_version``.
    """
    limit = _validate_max_line_bytes(max_line_bytes)
    body, _ = _strip_single_line_ending(raw)
    if len(body) > limit:
        raise SidecarProtocolError(f"pgsim proxy stdout line exceeded {limit} bytes")

    try:
        line = body.decode("utf-8").strip()
    except UnicodeDecodeError as exc:
        raise SidecarProtocolError(f"invalid UTF-8 from pgsim proxy stdout: {exc}") from exc
    if not line:
        return None

    try:
        decoded: object = json.loads(line)
    except json.JSONDecodeError as exc:
        raise SidecarProtocolError(f"invalid JSON from pgsim proxy stdout: {exc}: {line!r}") from exc

    if not isinstance(decoded, dict):
        raise SidecarProtocolError(
            f"malformed event JSON from pgsim proxy stdout (expected object): {line!r}"
        )

    if "schema_version" not in decoded:
        raise SidecarProtocolError(
            f"malformed event JSON from pgsim proxy stdout (missing 'schema_version'): {line!r}"
        )
    schema_version = decoded["schema_version"]
    if not _is_non_bool_int(schema_version) or schema_version != CLI_SCHEMA_VERSION:
        raise SidecarProtocolError(
            f"unsupported sidecar event schema_version: {schema_version!r}"
        )

    kind = decoded.get("event")
    if not isinstance(kind, str) or not kind:
        raise SidecarProtocolError(
            f"malformed event JSON from pgsim proxy stdout (missing string 'event' field): {line!r}"
        )

    if kind == "ready":
        return _parse_ready_event(decoded)
    if kind == "completed":
        return _parse_completed_event(decoded)
    if kind == "error":
        return _parse_error_event(decoded)
    return None


@dataclass(frozen=True, slots=True)
class SidecarConfig:
    """Validated immutable configuration for spawning ``pgsim proxy`` or ``pgsim replay``."""

    upstream: PostgresEndpoint
    binary: str
    listen: str = "127.0.0.1:0"
    rpc_listen: str = "127.0.0.1:0"
    seed: int | None = None
    max_preemptions: int | None = None
    yield_budget: int | None = None
    faults: tuple[str, ...] = ()
    fault_policy: FaultPolicy | None = None
    reset_sql: str | None = None
    trace_out: str | None = None
    replay_trace: str | None = None
    divergence: DivergenceMode | None = None
    extra_args: tuple[str, ...] = ()
    startup_timeout: float = DEFAULT_STARTUP_TIMEOUT_SECONDS
    shutdown_timeout: float = DEFAULT_SHUTDOWN_TIMEOUT_SECONDS

    def __post_init__(self) -> None:
        if not isinstance(self.upstream, PostgresEndpoint):
            raise ValueError(f"upstream must be a PostgresEndpoint, got {self.upstream!r}")
        if not isinstance(self.binary, str) or not self.binary.strip():
            raise ValueError("sidecar binary path must not be empty")
        if not isinstance(self.listen, str) or not self.listen:
            raise ValueError("listen address must not be empty")
        if not isinstance(self.rpc_listen, str) or not self.rpc_listen:
            raise ValueError("rpc_listen address must not be empty")
        if self.seed is not None and not _is_non_bool_int(self.seed):
            raise ValueError(f"seed must be an integer, got {self.seed!r}")
        if self.max_preemptions is not None and (
            not _is_non_bool_int(self.max_preemptions) or self.max_preemptions < 0
        ):
            raise ValueError(
                f"max_preemptions must be a non-negative integer, got {self.max_preemptions!r}"
            )
        if self.yield_budget is not None and (
            not _is_non_bool_int(self.yield_budget) or self.yield_budget < 1
        ):
            raise ValueError(
                f"yield_budget must be a positive integer, got {self.yield_budget!r}"
            )
        if self.fault_policy is not None and self.fault_policy not in _VALID_FAULT_POLICIES:
            raise ValueError(f"invalid fault_policy: {self.fault_policy!r}")
        if self.divergence is not None and self.divergence not in _VALID_DIVERGENCE_MODES:
            raise ValueError(f"invalid divergence mode: {self.divergence!r}")
        if not isinstance(self.faults, tuple) or not all(isinstance(f, str) for f in self.faults):
            raise ValueError("faults must be a tuple of strings")
        if not isinstance(self.extra_args, tuple) or not all(
            isinstance(a, str) for a in self.extra_args
        ):
            raise ValueError("extra_args must be a tuple of strings")
        _validate_timeout(self.startup_timeout, "startup_timeout")
        _validate_timeout(self.shutdown_timeout, "shutdown_timeout")

    @classmethod
    def create(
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
    ) -> SidecarConfig:
        """Build and validate a :class:`SidecarConfig`, resolving the binary via :func:`resolve_binary`."""
        resolved_binary = resolve_binary(binary)
        return cls(
            upstream=PostgresEndpoint.coerce(upstream),
            binary=resolved_binary,
            listen=listen,
            rpc_listen=rpc_listen,
            seed=seed,
            max_preemptions=max_preemptions,
            yield_budget=yield_budget,
            faults=tuple(faults),
            fault_policy=fault_policy,
            reset_sql=reset_sql,
            trace_out=os.fspath(trace_out) if trace_out is not None else None,
            replay_trace=os.fspath(replay_trace) if replay_trace is not None else None,
            divergence=divergence,
            extra_args=tuple(extra_args),
            startup_timeout=startup_timeout,
            shutdown_timeout=shutdown_timeout,
        )

    def build_command(self) -> tuple[str, ...]:
        """Build the immutable ``argv`` tuple for launching ``pgsim proxy`` or ``pgsim replay``."""
        upstream_url = self.upstream.to_url()
        if self.replay_trace is not None:
            cmd: list[str] = [
                self.binary,
                "replay",
                self.replay_trace,
                "--json",
                "--listen",
                self.listen,
                "--rpc-listen",
                self.rpc_listen,
                "--upstream",
                upstream_url,
            ]
            if self.divergence is not None:
                cmd.extend(["--divergence", self.divergence])
        else:
            cmd = [
                self.binary,
                "proxy",
                "--json",
                "--listen",
                self.listen,
                "--rpc-listen",
                self.rpc_listen,
                "--upstream",
                upstream_url,
            ]
            if self.seed is not None:
                cmd.extend(["--seed", str(self.seed)])
            if self.max_preemptions is not None:
                cmd.extend(["--max-preemptions", str(self.max_preemptions)])
            if self.yield_budget is not None:
                cmd.extend(["--yield-budget", str(self.yield_budget)])
            for fault in self.faults:
                cmd.extend(["--fault", fault])

        if self.fault_policy is not None:
            cmd.extend(["--fault-policy", self.fault_policy])
        if self.reset_sql is not None:
            cmd.extend(["--reset-sql", self.reset_sql])
        if self.trace_out is not None:
            cmd.extend(["--trace-out", self.trace_out])
        cmd.extend(self.extra_args)
        return tuple(cmd)
