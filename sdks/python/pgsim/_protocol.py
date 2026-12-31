"""Sans-IO closed ADTs, NDJSON codecs, and shared helpers for the ``pgsim`` Python SDK."""

from __future__ import annotations

import json
import math
import socket
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Final, Literal, TypeAlias

from .errors import (
    ControlRpcError,
    ProtocolMismatchError,
    SidecarProtocolError,
)
from .types import (
    CheckpointLabel,
    ChoiceDomain,
    DivergenceMode,
    EffectLabel,
    ExternalFault,
    FaultPolicy,
    HostPort,
    MAX_SIM_TIMESTAMP_MICROS,
    MAX_WORKER_ID,
    MIN_SIM_TIMESTAMP_MICROS,
    WorkerId,
    _MAX_U64,
    _validate_non_bool_int_range,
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

_OK_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status"})
_HELLO_RESPONSE_KEYS: Final[frozenset[str]] = frozenset(
    {"status", "protocol_version", "pgsim_version", "capabilities"}
)
_CHOICE_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "value"})
_STATUS_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "workers", "step"})
_CLOCK_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "now_us"})
_EXTERNAL_STEP_RESPONSE_KEYS: Final[frozenset[str]] = frozenset({"status", "fault"})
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
    "AdvanceClockRequest",
    "CLI_SCHEMA_VERSION",
    "CheckpointRequest",
    "ChooseRequest",
    "ChoiceResponse",
    "ClockNowRequest",
    "ClockResponse",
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
    "ExternalStepRequest",
    "ExternalStepResponse",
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
    "SidecarEvent",
    "StatusRequest",
    "StatusResponse",
    "UnparkedRequest",
    "WorkerState",
    "_set_tcp_nodelay",
    "_validate_max_line_bytes",
    "_validate_timeout",
    "decode_response_line",
    "encode_request_line",
    "expect_choice",
    "expect_clock",
    "expect_external_step",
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


def _freeze_json_value(raw: object, *, strict_containers: bool = True) -> JsonValue:
    if raw is None or isinstance(raw, (bool, int, float, str)):
        return raw
    seq_types: tuple[type[object], ...] = (list,) if strict_containers else (list, tuple)
    if isinstance(raw, seq_types):
        return tuple(
            _freeze_json_value(item, strict_containers=strict_containers)
            for item in raw
        )
    map_types: tuple[type[object], ...] = (dict,) if strict_containers else (Mapping,)
    if isinstance(raw, map_types):
        frozen: dict[str, JsonValue] = {}
        for key, value in raw.items():
            if not isinstance(key, str):
                raise ValueError(f"JSON object key must be str, got {type(key).__name__}")
            frozen[key] = _freeze_json_value(value, strict_containers=strict_containers)
        return MappingProxyType(frozen)
    raise ValueError(f"unsupported JSON value type: {type(raw).__name__}")


def _freeze_json_object_input(raw: object, context: str) -> Mapping[str, JsonValue]:
    if not isinstance(raw, Mapping):
        raise ValueError(f"expected mapping for {context}, got {type(raw).__name__}")
    frozen = _freeze_json_value(raw, strict_containers=False)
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
        frozen = _freeze_json_value(raw, strict_containers=True)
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
class ExternalStepRequest:
    """Schedule a cross-service external side-effect step for ``(worker, label)``."""

    worker: WorkerId
    label: EffectLabel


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
class ClockNowRequest:
    """Query the current virtual clock timestamp."""


@dataclass(frozen=True, slots=True)
class AdvanceClockRequest:
    """Advance the virtual clock by ``delta_us`` microseconds."""

    delta_us: int
    worker: WorkerId | None = None

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(
            self.delta_us, "delta_us", minimum=0, maximum=_MAX_U64
        )
        if self.worker is not None and not isinstance(self.worker, WorkerId):
            raise ValueError(
                f"worker must be a WorkerId or None, got {self.worker!r}"
            )


@dataclass(frozen=True, slots=True)
class ShutdownRequest:
    """Request graceful proxy and Control RPC server shutdown."""


RpcRequest: TypeAlias = (
    HelloRequest
    | RegisterRequest
    | CheckpointRequest
    | ExternalStepRequest
    | ParkedRequest
    | UnparkedRequest
    | DoneRequest
    | ChooseRequest
    | StatusRequest
    | ClockNowRequest
    | AdvanceClockRequest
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
class ClockResponse:
    """Current virtual UTC timestamp in microseconds since the Unix epoch."""

    now_us: int

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(
            self.now_us,
            "now_us",
            minimum=MIN_SIM_TIMESTAMP_MICROS,
            maximum=MAX_SIM_TIMESTAMP_MICROS,
        )


@dataclass(frozen=True, slots=True)
class ExternalStepResponse:
    """Outcome returned in reply to ``external_step``."""

    fault: ExternalFault | None = None

    def __post_init__(self) -> None:
        if self.fault is not None and not isinstance(self.fault, ExternalFault):
            raise ValueError(
                f"fault must be ExternalFault or None, got {self.fault!r}"
            )


@dataclass(frozen=True, slots=True)
class ErrorResponse:
    """Server error response (``{"status": "error", "message": ...}``)."""

    message: str


RpcResponse: TypeAlias = (
    OkResponse
    | HelloResponse
    | ChoiceResponse
    | StatusResponse
    | ClockResponse
    | ExternalStepResponse
    | ErrorResponse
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
        case ExternalStepRequest():
            payload = {
                "op": "external_step",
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
        case ClockNowRequest():
            payload = {"op": "clock_now"}
        case AdvanceClockRequest():
            if req.worker is not None:
                payload = {
                    "op": "advance_clock",
                    "worker": req.worker.value,
                    "delta_us": req.delta_us,
                }
            else:
                payload = {"op": "advance_clock", "delta_us": req.delta_us}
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
    if len(raw) > limit + 2:
        raise ControlRpcError(f"control RPC response line exceeded {limit} bytes")
    if raw.endswith(b"\r\n"):
        body = raw[:-2]
    elif raw.endswith(b"\n"):
        body = raw[:-1]
    else:
        body = raw
    if len(body) > limit:
        raise ControlRpcError(f"control RPC response line exceeded {limit} bytes")

    try:
        decoded: object = json.loads(body.decode("utf-8"))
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

    if status == "clock":
        _check_allowed_rpc_keys(decoded, _CLOCK_RESPONSE_KEYS, "clock")
        now_us = decoded.get("now_us")
        if (
            not _is_non_bool_int(now_us)
            or not isinstance(now_us, int)
            or now_us < MIN_SIM_TIMESTAMP_MICROS
            or now_us > MAX_SIM_TIMESTAMP_MICROS
        ):
            raise ControlRpcError(f"invalid now_us in clock response: {decoded!r}")
        return ClockResponse(now_us=now_us)

    if status == "external_step":
        _check_allowed_rpc_keys(decoded, _EXTERNAL_STEP_RESPONSE_KEYS, "external_step")
        raw_fault = decoded.get("fault")
        if raw_fault is None:
            return ExternalStepResponse(fault=None)
        try:
            fault = ExternalFault.parse(raw_fault)
        except ValueError as exc:
            raise ControlRpcError(
                f"invalid fault in external_step response: {exc}"
            ) from exc
        return ExternalStepResponse(fault=fault)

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


def expect_clock(resp: RpcResponse) -> int:
    """Validate ``resp`` is a :class:`ClockResponse` and return ``now_us``."""
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    if not isinstance(resp, ClockResponse):
        raise ControlRpcError(
            f"expected 'clock' response, got {resp!r}",
            status_code="unexpected_status",
        )
    return resp.now_us


def expect_external_step(resp: RpcResponse) -> ExternalFault | None:
    """Validate ``resp`` is an :class:`ExternalStepResponse` and return ``fault``."""
    if isinstance(resp, ErrorResponse):
        raise ControlRpcError(resp.message, status_code="error")
    if not isinstance(resp, ExternalStepResponse):
        raise ControlRpcError(
            f"expected 'external_step' response, got {resp!r}",
            status_code="unexpected_status",
        )
    return resp.fault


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
