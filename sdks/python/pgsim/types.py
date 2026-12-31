"""Frozen, slotted proof-carrying value types for the ``pgsim`` Python SDK."""

from __future__ import annotations

import os
import re
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from enum import Enum
from typing import Final, Literal, TypeAlias
from urllib.parse import quote

APP_NAME_PREFIX: Final[str] = "pgsim:"
DEFAULT_POSTGRES_PORT: Final[int] = 5432
MAX_CHECKPOINT_LABEL_BYTES: Final[int] = 128
MAX_EFFECT_LABEL_BYTES: Final[int] = MAX_CHECKPOINT_LABEL_BYTES
MAX_SIM_TIMESTAMP_MICROS: Final[int] = 253_402_300_799_999_999
MAX_WORKER_ID: Final[int] = 0xFFFF_FFFF
MIN_LISTEN_PORT: Final[int] = 0
MIN_SIM_TIMESTAMP_MICROS: Final[int] = 0
MIN_TCP_PORT: Final[int] = 1
MAX_TCP_PORT: Final[int] = 65535
VIRTUAL_CLOCK_SEARCH_PATH_SQL: Final[str] = (
    'SET search_path = pgsim_clock, "$user", public, pg_catalog;'
)
_MAX_U64: Final[int] = 0xFFFF_FFFF_FFFF_FFFF
_MAX_ASCII_CONTROL_BYTE: Final[int] = 0x1F
_DEL_CONTROL_BYTE: Final[int] = 0x7F
_APP_NAME_SAFE_CHARS: Final[str] = ":-_.~"
_ASCII_WHITESPACE: Final[str] = " \t\r\n\f\v"
_SQL_FINGERPRINT_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-f]{16}")
_ASCII_HEX_RE: Final[re.Pattern[str]] = re.compile(r"[0-9a-fA-F]+")
_CANONICAL_UINT_RE: Final[re.Pattern[str]] = re.compile(r"0|[1-9][0-9]*")
_SECRET_KV_KEYS: Final[frozenset[str]] = frozenset({"password", "sslpassword"})


def _redact_query_credentials(query: str) -> str:
    pairs: list[str] = []
    for pair in query.split("&"):
        if "=" in pair:
            key, _ = pair.split("=", 1)
            if key.strip().lower() in _SECRET_KV_KEYS:
                pairs.append(f"{key}=***")
                continue
        pairs.append(pair)
    return "&".join(pairs)


def _redact_kv_credentials(text: str) -> str:
    """Redact libpq/conninfo ``password=`` and ``sslpassword=`` values (quoted or unquoted)."""
    out: list[str] = []
    i = 0
    n = len(text)
    while i < n:
        at_boundary = i == 0 or text[i - 1] in " \t\r\n?&;,([{\"'"
        if at_boundary:
            matched_key: str | None = None
            lower_slice = text[i : i + 12].lower()
            for candidate in ("sslpassword", "password"):
                if lower_slice.startswith(candidate):
                    j = i + len(candidate)
                    while j < n and text[j] in " \t":
                        j += 1
                    if j < n and text[j] == "=":
                        matched_key = text[i : j + 1]
                        i = j + 1
                        while i < n and text[i] in " \t":
                            matched_key += text[i]
                            i += 1
                        break
            if matched_key is not None:
                out.append(matched_key)
                if i < n and text[i] in ("'", '"'):
                    quote_char = text[i]
                    i += 1
                    while i < n:
                        ch = text[i]
                        if ch == "\\" and i + 1 < n:
                            i += 2
                            continue
                        if ch == quote_char:
                            i += 1
                            break
                        i += 1
                    out.append(f"{quote_char}***{quote_char}")
                else:
                    while i < n and text[i] not in " \t\r\n&;,)]}\"'":
                        i += 1
                    out.append("***")
                continue
        out.append(text[i])
        i += 1
    return "".join(out)


def _redact_url_userinfo(segment: str) -> str:
    if ":" not in segment:
        return segment
    user, _ = segment.split(":", 1)
    return f"{user}:***"


def _redact_query_suffix(suffix: str) -> str:
    q_idx = suffix.find("?")
    if q_idx == -1:
        return suffix
    before_query = suffix[: q_idx + 1]
    after_qmark = suffix[q_idx + 1 :]
    if "#" in after_qmark:
        query_part, frag_part = after_qmark.split("#", 1)
        return f"{before_query}{_redact_query_credentials(query_part)}#{frag_part}"
    return f"{before_query}{_redact_query_credentials(after_qmark)}"


def _first_delim_index(text: str, delims: str = "/?#") -> int:
    end = len(text)
    for sep in delims:
        idx = text.find(sep)
        if idx != -1 and idx < end:
            end = idx
    return end


def _is_host_port_like(segment: str) -> bool:
    if segment.startswith("["):
        close_idx = segment.find("]")
        if close_idx == -1:
            return False
        rest = segment[close_idx + 1 :]
        if not rest:
            return True
        return rest.startswith(":") and len(rest) > 1 and rest[1:].isascii() and rest[1:].isdigit()
    if ":" not in segment:
        return False
    host, port = segment.rsplit(":", 1)
    return bool(host) and bool(port) and port.isascii() and port.isdigit()


def _after_looks_like_host_target(after: str) -> bool:
    delim = _first_delim_index(after)
    auth = after[:delim]
    return _is_host_port_like(auth) or (delim < len(after) and after[delim] == "/")


def _should_skip_userinfo_candidate(rest: str, at_pos: int) -> bool:
    before = rest[:at_pos]
    after = rest[at_pos + 1 :]
    if _after_looks_like_host_target(after):
        return False

    search_end = len(before)
    while True:
        prev_at = before.rfind("@", 0, search_end)
        if prev_at == -1:
            break
        search_end = prev_at
        if ":" not in rest[:prev_at]:
            continue
        between = rest[prev_at + 1 : at_pos]
        q_pos = between.find("?")
        h_pos = between.find("#")
        if q_pos != -1 and (h_pos == -1 or q_pos < h_pos) and "=" in between[q_pos + 1 :]:
            return True
        if h_pos != -1:
            before_hash = between[:h_pos]
            if "/" in before_hash or _is_host_port_like(before_hash):
                return True
    return False


def _find_userinfo_at_pos(rest: str) -> int | None:
    authority_end = _first_delim_index(rest)
    authority = rest[:authority_end]
    suffix = rest[authority_end:]
    if "@" in authority and "@" not in suffix:
        at_idx = authority.rfind("@")
        if ":" in authority[:at_idx]:
            return at_idx

    search_end = len(rest)
    while True:
        at_pos = rest.rfind("@", 0, search_end)
        if at_pos == -1:
            return None
        search_end = at_pos
        if ":" not in rest[:at_pos]:
            continue
        if _should_skip_userinfo_candidate(rest, at_pos):
            continue
        return at_pos


def _redact_schemeless_token(token: str) -> str:
    at_pos = _find_userinfo_at_pos(token)
    if at_pos is None:
        return token
    userinfo = token[:at_pos]
    after_at = _redact_query_suffix(token[at_pos + 1 :])
    return f"{_redact_url_userinfo(userinfo)}@{after_at}"


def _redact_url_credentials(url: str) -> str:
    """Redact passwords from PostgreSQL URLs, malformed URLs, or libpq conninfo strings."""
    if "://" in url:
        scheme, rest = url.split("://", 1)
        at_pos = _find_userinfo_at_pos(rest)
        if at_pos is not None:
            userinfo = rest[:at_pos]
            after_at = _redact_query_suffix(rest[at_pos + 1 :])
            return f"{scheme}://{_redact_url_userinfo(userinfo)}@{after_at}"
        return f"{scheme}://{_redact_query_suffix(rest)}"

    # Missing '://': redact libpq key=value passwords first, then any user:pass@host token.
    redacted = _redact_kv_credentials(url)
    if "@" not in redacted or ":" not in redacted:
        return redacted

    if not any(ch.isspace() for ch in redacted):
        return _redact_schemeless_token(redacted)

    parts = re.split(r"(\s+)", redacted)
    for idx in range(0, len(parts), 2):
        parts[idx] = _redact_schemeless_token(parts[idx])
    return "".join(parts)

__all__ = [
    "APP_NAME_PREFIX",
    "ActiveWorkers",
    "AttributionMode",
    "AttributionModeInput",
    "CheckpointLabel",
    "ChoiceDomain",
    "DEFAULT_POSTGRES_PORT",
    "DivergenceMode",
    "DivergenceModeInput",
    "EffectLabel",
    "ExploreDivergence",
    "ExploreDivergenceInput",
    "ExternalFault",
    "FaultKind",
    "FaultPolicy",
    "FaultPolicyInput",
    "HarnessEnv",
    "HostPort",
    "IsolationLevel",
    "ListenAddress",
    "MAX_CHECKPOINT_LABEL_BYTES",
    "MAX_EFFECT_LABEL_BYTES",
    "MAX_SIM_TIMESTAMP_MICROS",
    "MAX_TCP_PORT",
    "MAX_WORKER_ID",
    "MIN_LISTEN_PORT",
    "MIN_SIM_TIMESTAMP_MICROS",
    "MIN_TCP_PORT",
    "NonEmptyCommand",
    "PostgresEndpoint",
    "SamplingStrategy",
    "SamplingStrategyInput",
    "SiteKind",
    "SqlFingerprint",
    "UpstreamTlsMode",
    "UpstreamTlsModeInput",
    "VIRTUAL_CLOCK_SEARCH_PATH_SQL",
    "VerifyTraceStatus",
    "WorkerId",
]


def _validate_non_bool_int(raw: object, name: str) -> int:
    if isinstance(raw, bool) or not isinstance(raw, int):
        raise ValueError(f"{name} must be an integer, got {raw!r}")
    return raw


def _validate_non_bool_int_range(
    raw: object,
    name: str,
    *,
    minimum: int = 0,
    maximum: int | None = None,
) -> int:
    checked = _validate_non_bool_int(raw, name)
    if checked < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {checked}")
    if maximum is not None and checked > maximum:
        raise ValueError(f"{name} must be <= {maximum}, got {checked}")
    return checked


def _parse_strict_uint_str(raw: str, name: str) -> int:
    if _CANONICAL_UINT_RE.fullmatch(raw) is None:
        raise ValueError(f"invalid {name} {raw!r}")
    return int(raw)


def _parse_port_str(raw: str, context: str, *, min_port: int = MIN_TCP_PORT) -> int:
    if _CANONICAL_UINT_RE.fullmatch(raw) is None:
        raise ValueError(f"invalid TCP port {raw!r} in {context!r}")
    port = int(raw)
    if port < min_port or port > MAX_TCP_PORT:
        raise ValueError(f"TCP port out of range ({port}) in {context!r}")
    return port


def _parse_socket_addr_parts(addr: str, *, min_port: int) -> tuple[str, int]:
    if not isinstance(addr, str) or not addr:
        raise ValueError("socket address must not be empty")

    if addr.startswith("["):
        closing = addr.find("]")
        if closing == -1:
            raise ValueError(f"invalid socket address {addr!r}: unclosed IPv6 bracket")
        host = addr[1:closing]
        after = addr[closing + 1 :]
        if not after.startswith(":"):
            raise ValueError(f"invalid socket address {addr!r}: missing port")
        port = _parse_port_str(after[1:], addr, min_port=min_port)
    else:
        if ":" not in addr:
            raise ValueError(f"invalid socket address {addr!r}: missing port")
        host, port_str = addr.rsplit(":", 1)
        if ":" in host:
            raise ValueError(f"invalid socket address {addr!r}: IPv6 host must be bracketed")
        port = _parse_port_str(port_str, addr, min_port=min_port)

    if not host:
        raise ValueError(f"invalid socket address {addr!r}: missing host")

    return host, port


def _normalize_host(host: str, context: str) -> str:
    if not isinstance(host, str) or not host:
        raise ValueError(f"invalid host in {context!r}: must be a non-empty string")
    normalized = host
    if normalized.startswith("[") and normalized.endswith("]"):
        normalized = normalized[1:-1]
    if not normalized:
        raise ValueError(f"invalid host in {context!r}: must be a non-empty string")
    if "[" in normalized or "]" in normalized:
        raise ValueError(f"invalid host in {context!r}: unmatched IPv6 bracket")
    return normalized


def _parse_url_host_port(host_port: str, original_url: str) -> HostPort:
    safe_url = _redact_url_credentials(original_url)
    if host_port.startswith("["):
        closing = host_port.find("]")
        if closing == -1:
            raise ValueError(f"invalid postgres URL {safe_url!r}: unclosed IPv6 bracket")
        host = host_port[1:closing]
        after = host_port[closing + 1 :]
        if after == "":
            port = DEFAULT_POSTGRES_PORT
        elif after.startswith(":"):
            port = _parse_port_str(after[1:], safe_url)
        else:
            raise ValueError(
                f"invalid postgres URL {safe_url!r}: unexpected characters after IPv6 host"
            )
    elif ":" in host_port:
        host, port_str = host_port.rsplit(":", 1)
        if ":" in host:
            raise ValueError(f"invalid postgres URL {safe_url!r}: IPv6 host must be bracketed")
        port = _parse_port_str(port_str, safe_url)
    else:
        host = host_port
        port = DEFAULT_POSTGRES_PORT

    if not host:
        raise ValueError(f"invalid postgres URL {safe_url!r}: missing host")

    return HostPort(host=host, port=port)


@dataclass(frozen=True, slots=True)
class WorkerId:
    """Validated unsigned 32-bit logical worker identifier (``0..=4294967295``)."""

    value: int

    def __post_init__(self) -> None:
        checked = _validate_non_bool_int(self.value, "worker_id")
        if checked < 0 or checked > MAX_WORKER_ID:
            raise ValueError(f"worker_id must be in 0..={MAX_WORKER_ID}, got {checked}")

    @classmethod
    def parse(cls, raw: int | str) -> WorkerId:
        """Parse an integer or strict ASCII decimal string into a :class:`WorkerId`."""
        if isinstance(raw, str):
            value = _parse_strict_uint_str(raw, "worker_id")
        else:
            value = _validate_non_bool_int(raw, "worker_id")
        return cls(value)

    @classmethod
    def coerce(cls, raw: WorkerId | int) -> WorkerId:
        """Return ``raw`` if already a :class:`WorkerId`, otherwise parse it."""
        if isinstance(raw, WorkerId):
            return raw
        return cls.parse(raw)

    @classmethod
    def parse_cli(cls, raw: WorkerId | int | str) -> WorkerId:
        """Parse a CLI ``--worker`` value (``<u32>`` or ``w<u32>``)."""
        if isinstance(raw, WorkerId):
            return raw
        if isinstance(raw, str):
            digits = raw[1:] if raw.startswith("w") else raw
            if _CANONICAL_UINT_RE.fullmatch(digits) is None:
                raise ValueError(
                    f"invalid worker id {raw!r}: expected non-negative integer or 'w<id>'"
                )
            return cls(int(digits))
        return cls.parse(raw)

    @property
    def application_name(self) -> str:
        """Canonical PostgreSQL ``application_name`` for this worker."""
        return f"{APP_NAME_PREFIX}{self.value}"


@dataclass(frozen=True, slots=True)
class ChoiceDomain:
    """Validated positive cardinality for a deterministic ``choose`` operation."""

    length: int

    def __post_init__(self) -> None:
        checked = _validate_non_bool_int(self.length, "domain_len")
        if checked < 1:
            raise ValueError(f"domain_len must be >= 1, got {checked}")

    @classmethod
    def parse(cls, raw: int) -> ChoiceDomain:
        """Validate and construct a :class:`ChoiceDomain` from a positive non-bool integer."""
        return cls(_validate_non_bool_int(raw, "domain_len"))

    @classmethod
    def coerce(cls, raw: ChoiceDomain | int) -> ChoiceDomain:
        """Return ``raw`` if already a :class:`ChoiceDomain`, otherwise parse it."""
        if isinstance(raw, ChoiceDomain):
            return raw
        return cls.parse(raw)

    @classmethod
    def from_range(cls, start: int, stop: int) -> tuple[int, ChoiceDomain]:
        """Validate a half-open integer range ``[start, stop)`` and return ``(start, domain)``."""
        checked_start = _validate_non_bool_int(start, "start")
        checked_stop = _validate_non_bool_int(stop, "stop")
        if checked_stop <= checked_start:
            raise ValueError(
                f"any_range requires stop > start, got [{checked_start}, {checked_stop})"
            )
        return checked_start, cls(checked_stop - checked_start)


def _validate_redacted_label(value: str, label_name: str) -> None:
    if not isinstance(value, str):
        raise ValueError(f"{label_name} must be a str, got {type(value).__name__}")
    if not value:
        raise ValueError(f"{label_name} must not be empty")
    encoded = value.encode("utf-8")
    if len(encoded) > MAX_CHECKPOINT_LABEL_BYTES:
        raise ValueError(
            f"{label_name} exceeds {MAX_CHECKPOINT_LABEL_BYTES} UTF-8 bytes "
            f"({len(encoded)})"
        )
    if any(b <= _MAX_ASCII_CONTROL_BYTE or b == _DEL_CONTROL_BYTE for b in encoded):
        raise ValueError(f"{label_name} must not contain ASCII control characters")


@dataclass(frozen=True, slots=True)
class CheckpointLabel:
    """Validated non-secret developer checkpoint label (1..=128 UTF-8 bytes, no controls)."""

    value: str

    def __post_init__(self) -> None:
        _validate_redacted_label(self.value, "checkpoint label")

    @classmethod
    def parse(cls, raw: str) -> CheckpointLabel:
        """Validate ``raw`` and construct a :class:`CheckpointLabel`."""
        return cls(raw)

    @classmethod
    def coerce(cls, raw: CheckpointLabel | str) -> CheckpointLabel:
        """Return ``raw`` if already a :class:`CheckpointLabel`, otherwise parse it."""
        if isinstance(raw, CheckpointLabel):
            return raw
        return cls.parse(raw)


@dataclass(frozen=True, slots=True)
class EffectLabel:
    """Validated non-secret external side-effect label (1..=128 UTF-8 bytes, no controls)."""

    value: str

    def __post_init__(self) -> None:
        _validate_redacted_label(self.value, "effect label")

    @classmethod
    def parse(cls, raw: str) -> EffectLabel:
        """Validate ``raw`` and construct an :class:`EffectLabel`."""
        return cls(raw)

    @classmethod
    def coerce(cls, raw: EffectLabel | str) -> EffectLabel:
        """Return ``raw`` if already an :class:`EffectLabel`, otherwise parse it."""
        if isinstance(raw, EffectLabel):
            return raw
        return cls.parse(raw)


@dataclass(frozen=True, slots=True)
class HostPort:
    """Validated TCP endpoint with normalized unbracketed host and port in ``1..=65535``."""

    host: str
    port: int

    def __post_init__(self) -> None:
        normalized = _normalize_host(self.host, f"{self.host}:{self.port}")
        object.__setattr__(self, "host", normalized)
        checked_port = _validate_non_bool_int(self.port, "port")
        if checked_port < MIN_TCP_PORT or checked_port > MAX_TCP_PORT:
            raise ValueError(
                f"TCP port must be in {MIN_TCP_PORT}..={MAX_TCP_PORT}, got {checked_port}"
            )

    @classmethod
    def parse(cls, addr: str) -> HostPort:
        """Parse an IPv4/hostname ``host:port`` or bracketed IPv6 ``[host]:port`` string."""
        host, port = _parse_socket_addr_parts(addr, min_port=MIN_TCP_PORT)
        return cls(host=host, port=port)

    @classmethod
    def coerce(cls, raw: HostPort | str) -> HostPort:
        """Return ``raw`` if already a :class:`HostPort`, otherwise parse it."""
        if isinstance(raw, HostPort):
            return raw
        return cls.parse(raw)

    def format_authority(self) -> str:
        """Format as ``host:port``, bracketing IPv6 literals without re-validating."""
        if ":" in self.host:
            return f"[{self.host}]:{self.port}"
        return f"{self.host}:{self.port}"


@dataclass(frozen=True, slots=True)
class ListenAddress:
    """Validated TCP bind address with normalized host and port in ``0..=65535``."""

    host: str
    port: int

    def __post_init__(self) -> None:
        normalized = _normalize_host(self.host, f"{self.host}:{self.port}")
        object.__setattr__(self, "host", normalized)
        _validate_non_bool_int_range(
            self.port, "port", minimum=MIN_LISTEN_PORT, maximum=MAX_TCP_PORT
        )

    @classmethod
    def parse(cls, addr: str) -> ListenAddress:
        """Parse an IPv4/hostname ``host:port`` or bracketed IPv6 ``[host]:port`` bind address."""
        host, port = _parse_socket_addr_parts(addr, min_port=MIN_LISTEN_PORT)
        return cls(host=host, port=port)

    @classmethod
    def coerce(cls, raw: ListenAddress | HostPort | str) -> ListenAddress:
        """Return ``raw`` if already a :class:`ListenAddress`, otherwise parse it."""
        if isinstance(raw, ListenAddress):
            return raw
        if isinstance(raw, HostPort):
            return cls(host=raw.host, port=raw.port)
        return cls.parse(raw)

    def format_authority(self) -> str:
        """Format as ``host:port``, bracketing IPv6 literals without re-validating."""
        if ":" in self.host:
            return f"[{self.host}]:{self.port}"
        return f"{self.host}:{self.port}"


class _ParsedStrEnum(str, Enum):
    """Base class for validated snake_case protocol enums compatible with Python 3.10+."""

    def __str__(self) -> str:
        return self.value

    @classmethod
    def parse(cls, raw: str):
        """Parse a canonical snake_case string into this enum."""
        if not isinstance(raw, str):
            raise ValueError(f"invalid {cls.__name__} {raw!r}: expected str")
        try:
            return cls(raw)
        except ValueError as exc:
            allowed = sorted(member.value for member in cls)
            raise ValueError(
                f"invalid {cls.__name__} {raw!r}: expected one of {allowed}"
            ) from exc

    @classmethod
    def coerce(cls, raw: str):
        """Return ``raw`` if already an instance of this enum, otherwise parse it."""
        if isinstance(raw, cls):
            return raw
        return cls.parse(raw)


class AttributionMode(_ParsedStrEnum):
    """Connection-to-worker attribution mode for ``pgsim-proxy``."""

    EXPLICIT = "explicit"
    DYNAMIC_SESSION = "dynamic_session"
    AUTO_ASSIGN = "auto_assign"


class FaultPolicy(_ParsedStrEnum):
    """Policy controlling how ``pgsim`` handles unmatched scheduled faults."""

    STRICT = "strict"
    PERMISSIVE = "permissive"


class DivergenceMode(_ParsedStrEnum):
    """Behavior when ``pgsim replay`` encounters a schedule or choice divergence."""

    STRICT = "strict"
    FALLBACK = "fallback"


class ExploreDivergence(_ParsedStrEnum):
    """Behavior when ``pgsim explore`` encounters a non-deterministic divergence."""

    FAIL_FAST = "fail_fast"
    SKIP_AND_CONTINUE = "skip_and_continue"


class SamplingStrategy(_ParsedStrEnum):
    """Fault-site sampling strategy for ``pgsim sweep``."""

    UNIFORM = "uniform"
    PREFIX = "prefix"


class FaultKind(_ParsedStrEnum):
    """Supported fault-injection classes emitted by the ``pgsim`` CLI and wire protocol."""

    AMBIGUOUS_COMMIT = "ambiguous_commit"
    SERIALIZATION_FAILURE = "serialization_failure"
    DEADLOCK_DETECTED = "deadlock_detected"
    LOCK_NOT_AVAILABLE = "lock_not_available"
    STATEMENT_TIMEOUT = "statement_timeout"
    READ_ONLY_TRANSACTION = "read_only_transaction"
    DISCONNECT = "disconnect"


class ExternalFault(_ParsedStrEnum):
    """Fault classes injectable at cross-service external side-effect boundaries."""

    TIMEOUT = "timeout"
    UNAVAILABLE = "unavailable"
    AMBIGUOUS_OUTCOME = "ambiguous_outcome"


class SiteKind(_ParsedStrEnum):
    """Wire boundary site classifications observed by the proxy."""

    EXECUTABLE_QUERY = "executable_query"
    COMMIT_BOUNDARY = "commit_boundary"
    AUTOCOMMIT_DML = "autocommit_dml"


class IsolationLevel(_ParsedStrEnum):
    """Effective PostgreSQL transaction isolation level recorded at a fault site."""

    READ_UNCOMMITTED = "read_uncommitted"
    READ_COMMITTED = "read_committed"
    REPEATABLE_READ = "repeatable_read"
    SERIALIZABLE = "serializable"


class VerifyTraceStatus(_ParsedStrEnum):
    """Per-trace outcome status emitted by ``pgsim verify``."""

    PASSED = "passed"
    FAILED = "failed"
    DIVERGED = "diverged"
    ERROR = "error"


class UpstreamTlsMode(_ParsedStrEnum):
    """Upstream TLS verification mode for proxy-to-PostgreSQL connections."""

    DISABLED = "disabled"
    REQUIRE = "require"
    VERIFY_CA = "verify_ca"
    VERIFY_FULL = "verify_full"


AttributionModeInput: TypeAlias = (
    AttributionMode | Literal["explicit", "dynamic_session", "auto_assign"]
)
FaultPolicyInput: TypeAlias = FaultPolicy | Literal["strict", "permissive"]
DivergenceModeInput: TypeAlias = DivergenceMode | Literal["strict", "fallback"]
ExploreDivergenceInput: TypeAlias = (
    ExploreDivergence | Literal["fail_fast", "skip_and_continue"]
)
SamplingStrategyInput: TypeAlias = SamplingStrategy | Literal["uniform", "prefix"]
UpstreamTlsModeInput: TypeAlias = (
    UpstreamTlsMode | Literal["disabled", "require", "verify_ca", "verify_full"]
)


@dataclass(frozen=True, slots=True)
class SqlFingerprint:
    """Validated canonical 16-character lowercase hexadecimal SQL fingerprint."""

    value: str

    def __post_init__(self) -> None:
        if not isinstance(self.value, str) or _SQL_FINGERPRINT_RE.fullmatch(self.value) is None:
            raise ValueError(
                f"sql_fingerprint must be 16 lowercase hex chars, got {self.value!r}"
            )

    def __str__(self) -> str:
        return self.value

    @classmethod
    def parse(cls, raw: str) -> SqlFingerprint:
        """Strictly parse a 16-character lowercase hexadecimal fingerprint."""
        return cls(raw)

    @classmethod
    def coerce(cls, raw: SqlFingerprint | str) -> SqlFingerprint:
        """Return ``raw`` if already a :class:`SqlFingerprint`, otherwise parse it strictly."""
        if isinstance(raw, SqlFingerprint):
            return raw
        return cls.parse(raw)

    @classmethod
    def parse_cli(cls, raw: SqlFingerprint | str) -> SqlFingerprint:
        """Parse a CLI ``--fingerprint`` value (optional ``0x`` prefix, 1..=16 hex digits)."""
        if isinstance(raw, SqlFingerprint):
            return raw
        if not isinstance(raw, str):
            raise ValueError(
                f"sql_fingerprint must be a hex string, got {type(raw).__name__}"
            )
        trimmed = raw[2:] if raw.startswith(("0x", "0X")) else raw
        if not trimmed or _ASCII_HEX_RE.fullmatch(trimmed) is None:
            raise ValueError(
                f"invalid sql_fingerprint {raw!r}: expected hexadecimal u64 fingerprint"
            )
        numeric = int(trimmed, 16)
        if numeric > _MAX_U64:
            raise ValueError(
                f"invalid sql_fingerprint {raw!r}: hexadecimal fingerprint overflows u64"
            )
        return cls(f"{numeric:016x}")


@dataclass(frozen=True, slots=True)
class NonEmptyCommand:
    """Immutable non-empty argv tuple of non-empty strings for CLI harness execution."""

    parts: tuple[str, ...]

    def __post_init__(self) -> None:
        if not isinstance(self.parts, tuple):
            raise TypeError("NonEmptyCommand.parts must be a tuple of strings")
        if not self.parts:
            raise ValueError("command must not be empty")
        for part in self.parts:
            if not isinstance(part, str):
                raise TypeError(
                    f"command entries must be str, got {type(part).__name__}"
                )
            if not part:
                raise ValueError("command entries must not be empty")

    @classmethod
    def parse(cls, command: Sequence[str]) -> NonEmptyCommand:
        """Validate a sequence of non-empty strings without silently stringifying entries."""
        if isinstance(command, (str, bytes)):
            raise TypeError("command must be a sequence of strings, not a raw str/bytes")
        return cls(tuple(command))

    @classmethod
    def coerce(cls, command: NonEmptyCommand | Sequence[str]) -> NonEmptyCommand:
        """Return ``command`` if already a :class:`NonEmptyCommand`, otherwise parse it."""
        if isinstance(command, NonEmptyCommand):
            return command
        return cls.parse(command)

    def __len__(self) -> int:
        return len(self.parts)

    def __iter__(self) -> Iterator[str]:
        return iter(self.parts)

    def to_list(self) -> list[str]:
        """Return a mutable list copy of the command parts."""
        return list(self.parts)


@dataclass(frozen=True, slots=True)
class PostgresEndpoint:
    """Parsed ``postgres://`` or ``postgresql://`` connection URL."""

    scheme: Literal["postgres", "postgresql"]
    userinfo: str | None
    endpoint: HostPort
    path: str
    query_params: tuple[str, ...]
    fragment: str | None

    def __post_init__(self) -> None:
        if self.scheme not in ("postgres", "postgresql"):
            raise ValueError(
                f"invalid postgres URL scheme {self.scheme!r}: expected 'postgres' or 'postgresql'"
            )
        if not isinstance(self.endpoint, HostPort):
            raise ValueError(f"endpoint must be a HostPort, got {self.endpoint!r}")
        if self.userinfo is not None and not isinstance(self.userinfo, str):
            raise ValueError(f"userinfo must be str or None, got {self.userinfo!r}")
        if not isinstance(self.path, str) or (self.path and not self.path.startswith("/")):
            raise ValueError(f"path must be empty or start with '/', got {self.path!r}")
        if not isinstance(self.query_params, tuple) or not all(
            isinstance(param, str) for param in self.query_params
        ):
            raise ValueError("query_params must be a tuple of strings")
        if self.fragment is not None and not isinstance(self.fragment, str):
            raise ValueError(f"fragment must be str or None, got {self.fragment!r}")

    @classmethod
    def parse(cls, url: str) -> PostgresEndpoint:
        """Parse and validate a ``postgres://`` or ``postgresql://`` connection URL."""
        if not isinstance(url, str):
            raise ValueError(f"postgres URL must be a str, got {type(url).__name__}")
        scheme: Literal["postgres", "postgresql"]
        if url.startswith("postgres://"):
            scheme = "postgres"
            rest = url[len("postgres://") :]
        elif url.startswith("postgresql://"):
            scheme = "postgresql"
            rest = url[len("postgresql://") :]
        else:
            safe_url = _redact_url_credentials(url)
            raise ValueError(
                f"invalid postgres URL {safe_url!r}: expected postgres:// or postgresql:// scheme"
            )

        if "#" in rest:
            before_fragment, fragment = rest.split("#", 1)
        else:
            before_fragment, fragment = rest, None

        if "?" in before_fragment:
            before_query, query = before_fragment.split("?", 1)
        else:
            before_query, query = before_fragment, None

        if "/" in before_query:
            authority, path_rest = before_query.split("/", 1)
            path = f"/{path_rest}"
        else:
            authority, path = before_query, ""

        if "@" in authority:
            userinfo, host_port = authority.rsplit("@", 1)
        else:
            userinfo, host_port = None, authority

        endpoint = _parse_url_host_port(host_port, url)
        params = tuple(pair for pair in query.split("&") if pair) if query is not None else ()

        return cls(
            scheme=scheme,
            userinfo=userinfo,
            endpoint=endpoint,
            path=path,
            query_params=params,
            fragment=fragment,
        )

    @classmethod
    def coerce(cls, raw: PostgresEndpoint | str) -> PostgresEndpoint:
        """Return ``raw`` if already a :class:`PostgresEndpoint`, otherwise parse it."""
        if isinstance(raw, PostgresEndpoint):
            return raw
        return cls.parse(raw)

    def with_target(self, target: HostPort, app_name: str) -> PostgresEndpoint:
        """Return a copy targeting ``target`` with ``application_name`` set to ``app_name``."""
        if not isinstance(target, HostPort):
            raise ValueError(f"target must be a HostPort, got {target!r}")
        if not isinstance(app_name, str):
            raise ValueError(f"app_name must be a str, got {type(app_name).__name__}")

        kept = [
            pair for pair in self.query_params if pair.split("=", 1)[0] != "application_name"
        ]
        encoded_app_name = quote(app_name, safe=_APP_NAME_SAFE_CHARS)
        kept.append(f"application_name={encoded_app_name}")

        return PostgresEndpoint(
            scheme=self.scheme,
            userinfo=self.userinfo,
            endpoint=target,
            path=self.path,
            query_params=tuple(kept),
            fragment=self.fragment,
        )

    def to_url(self) -> str:
        """Serialize this endpoint back to a ``postgres://`` or ``postgresql://`` URL string."""
        prefix = f"{self.scheme}://"
        if self.userinfo is not None:
            prefix += f"{self.userinfo}@"

        rebuilt = f"{prefix}{self.endpoint.format_authority()}{self.path}"
        if self.query_params:
            rebuilt += f"?{'&'.join(self.query_params)}"
        if self.fragment is not None:
            rebuilt += f"#{self.fragment}"
        return rebuilt


@dataclass(frozen=True, slots=True)
class ActiveWorkers:
    """Parsed ``PGSIM_WORKERS`` filter where ``subset=None`` means all workers are active."""

    subset: frozenset[WorkerId] | None

    def __post_init__(self) -> None:
        if self.subset is None:
            return
        if not isinstance(self.subset, frozenset) or not all(
            isinstance(wid, WorkerId) for wid in self.subset
        ):
            raise ValueError("ActiveWorkers.subset must be a frozenset[WorkerId] or None")
        if len(self.subset) == 0:
            raise ValueError("ActiveWorkers.subset must not be empty when specified")

    @classmethod
    def parse(cls, raw: str | None) -> ActiveWorkers:
        """Parse ``PGSIM_WORKERS`` matching ``spec/vectors/env-parse.json``."""
        if raw is None:
            return cls(None)
        if not isinstance(raw, str):
            raise ValueError(f"PGSIM_WORKERS must be a str or None, got {type(raw).__name__}")
        if not raw.strip(_ASCII_WHITESPACE):
            raise ValueError("PGSIM_WORKERS must not be empty or whitespace-only")

        workers: set[WorkerId] = set()
        for part in raw.split(","):
            token = part.strip(_ASCII_WHITESPACE)
            if _CANONICAL_UINT_RE.fullmatch(token) is None:
                raise ValueError(f"invalid worker id {part!r} in PGSIM_WORKERS={raw!r}")
            try:
                workers.add(WorkerId.parse(token))
            except ValueError as exc:
                raise ValueError(
                    f"worker id out of range ({token}) in PGSIM_WORKERS={raw!r}"
                ) from exc

        return cls(frozenset(workers))

    def includes(self, wid: WorkerId) -> bool:
        """Return ``True`` when ``wid`` is active under this filter."""
        if self.subset is None:
            return True
        return wid in self.subset

    @property
    def is_all(self) -> bool:
        """Return ``True`` when no worker subset restriction is active."""
        return self.subset is None


def _require_env(env: Mapping[str, str], key: str) -> str:
    value = env.get(key)
    if not value:
        raise ValueError(f"missing required environment variable {key}")
    return value


def _parse_run_index(env: Mapping[str, str]) -> int:
    raw = env.get("PGSIM_RUN_INDEX", "0")
    return _parse_strict_uint_str(raw, "PGSIM_RUN_INDEX")


@dataclass(frozen=True, slots=True)
class HarnessEnv:
    """Validated bundle of ``PGSIM_*`` environment variables for harness runs."""

    rpc_addr: HostPort
    proxy_addr: HostPort
    upstream_url: PostgresEndpoint
    proxy_url: PostgresEndpoint
    run_index: int
    phase: str
    active_workers: ActiveWorkers

    def __post_init__(self) -> None:
        checked_index = _validate_non_bool_int(self.run_index, "run_index")
        if checked_index < 0:
            raise ValueError(f"run_index must be >= 0, got {checked_index}")

    @classmethod
    def from_mapping(cls, env: Mapping[str, str] | None = None) -> HarnessEnv:
        """Parse and eagerly validate ``PGSIM_*`` variables from ``env`` (or ``os.environ``)."""
        source = os.environ if env is None else env
        rpc_addr = HostPort.parse(_require_env(source, "PGSIM_RPC_ADDR"))
        proxy_addr = HostPort.parse(_require_env(source, "PGSIM_PROXY_ADDR"))
        upstream_url = PostgresEndpoint.parse(_require_env(source, "PGSIM_UPSTREAM_URL"))
        raw_proxy_url = source.get("PGSIM_PROXY_URL")
        proxy_url = PostgresEndpoint.parse(raw_proxy_url) if raw_proxy_url else upstream_url
        run_index = _parse_run_index(source)
        phase = source.get("PGSIM_PHASE", "")
        active_workers = ActiveWorkers.parse(source.get("PGSIM_WORKERS"))
        return cls(
            rpc_addr=rpc_addr,
            proxy_addr=proxy_addr,
            upstream_url=upstream_url,
            proxy_url=proxy_url,
            run_index=run_index,
            phase=phase,
            active_workers=active_workers,
        )
