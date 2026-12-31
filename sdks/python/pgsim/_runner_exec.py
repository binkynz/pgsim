"""CLI argument validation, argv assembly, and subprocess execution for runners."""

from __future__ import annotations

import atexit
import json
import os
import re
import signal
import subprocess
import threading
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Final, Protocol

from ._protocol import (
    DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS,
    DEFAULT_TERMINATE_GRACE_SECONDS,
    _validate_timeout,
)
from .binary import resolve_binary
from .errors import SidecarError, SidecarProtocolError
from .types import (
    AttributionMode,
    AttributionModeInput,
    EffectLabel,
    ExternalFault,
    FaultKind,
    FaultPolicy,
    FaultPolicyInput,
    MAX_SIM_TIMESTAMP_MICROS,
    MAX_WORKER_ID,
    MIN_SIM_TIMESTAMP_MICROS,
    PostgresEndpoint,
    SqlFingerprint,
    UpstreamTlsMode,
    UpstreamTlsModeInput,
    WorkerId,
    _CANONICAL_UINT_RE,
    _MAX_U64,
    _after_looks_like_host_target,
    _redact_kv_credentials,
    _redact_schemeless_token,
    _redact_url_credentials,
)


def _validate_extra_args(extra_args: Sequence[str]) -> list[str]:
    if isinstance(extra_args, (str, bytes)):
        raise TypeError("extra_args must be a sequence of strings, not a raw str/bytes")
    items: list[str] = []
    for arg in extra_args:
        if not isinstance(arg, str):
            raise TypeError(f"extra_args entries must be str, got {type(arg).__name__}")
        if arg == "--":
            raise ValueError("extra_args must not contain '--'")
        items.append(arg)
    return items


def _validate_fault_spec(raw: str) -> str:
    if not isinstance(raw, str):
        raise TypeError(f"faults entries must be str, got {type(raw).__name__}")
    parts = raw.split(":")
    if len(parts) != 3:
        raise ValueError(f"invalid fault spec {raw!r}: expected <worker:site:kind>")
    worker_part, site_part, kind_part = parts
    try:
        WorkerId.parse_cli(worker_part)
    except ValueError as exc:
        raise ValueError(f"invalid fault spec {raw!r}: {exc}") from exc
    if _CANONICAL_UINT_RE.fullmatch(site_part) is None:
        raise ValueError(
            f"invalid fault spec {raw!r}: site index must be a canonical unsigned integer"
        )
    try:
        FaultKind.parse(kind_part)
    except ValueError as exc:
        raise ValueError(f"invalid fault spec {raw!r}: {exc}") from exc
    return raw


def _validate_fault_specs(faults: Sequence[str]) -> list[str]:
    if isinstance(faults, (str, bytes)):
        raise TypeError("faults must be a sequence of strings, not a raw str/bytes")
    return [_validate_fault_spec(spec) for spec in faults]


@dataclass(frozen=True, slots=True)
class _ParsedExternalFaultSpec:
    worker: WorkerId
    label: EffectLabel | None
    occurrence: int
    fault: ExternalFault
    raw: str

    def to_cli_arg(self) -> str:
        return self.raw


def _parse_u32_digits(raw: str, *, context: str, field_name: str) -> int:
    if not raw or not (raw.isascii() and raw.isdigit()):
        raise ValueError(
            f"invalid external fault spec {context!r}: {field_name} must be an unsigned integer"
        )
    value = int(raw, 10)
    if value > MAX_WORKER_ID:
        raise ValueError(
            f"invalid external fault spec {context!r}: {field_name} overflows u32"
        )
    return value


def _parse_external_fault_spec(raw: str) -> _ParsedExternalFaultSpec:
    if not isinstance(raw, str):
        raise TypeError(
            f"external_faults entries must be str, got {type(raw).__name__}"
        )

    worker_sep = raw.find(":")
    if worker_sep == -1:
        raise ValueError(
            f"invalid external fault spec {raw!r}: "
            "expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>"
        )

    worker_raw = raw[:worker_sep]
    rest = raw[worker_sep + 1 :]
    fault_sep = rest.rfind(":")
    if fault_sep == -1:
        raise ValueError(
            f"invalid external fault spec {raw!r}: "
            "expected <worker>:<occurrence>:<fault> or <worker>:<label>:<occurrence>:<fault>"
        )

    before_fault = rest[:fault_sep]
    fault_raw = rest[fault_sep + 1 :]
    label_sep = before_fault.rfind(":")
    if label_sep != -1:
        label_raw = before_fault[:label_sep]
        occurrence_raw = before_fault[label_sep + 1 :]
        try:
            label: EffectLabel | None = EffectLabel.parse(label_raw)
        except ValueError as exc:
            raise ValueError(f"invalid external fault spec {raw!r}: {exc}") from exc
    else:
        label = None
        occurrence_raw = before_fault

    worker_digits = worker_raw[1:] if worker_raw.startswith("w") else worker_raw
    worker = WorkerId(
        _parse_u32_digits(worker_digits, context=raw, field_name="worker id")
    )
    occurrence = _parse_u32_digits(
        occurrence_raw, context=raw, field_name="occurrence index"
    )
    try:
        fault = ExternalFault.parse(fault_raw)
    except ValueError as exc:
        raise ValueError(f"invalid external fault spec {raw!r}: {exc}") from exc

    return _ParsedExternalFaultSpec(
        worker=worker,
        label=label,
        occurrence=occurrence,
        fault=fault,
        raw=raw,
    )


def _parse_external_fault_specs(
    external_faults: Sequence[str],
) -> tuple[_ParsedExternalFaultSpec, ...]:
    if isinstance(external_faults, (str, bytes)):
        raise TypeError(
            "external_faults must be a sequence of strings, not a raw str/bytes"
        )
    return tuple(_parse_external_fault_spec(spec) for spec in external_faults)


def _append_external_fault_args(
    cmd: list[str],
    external_faults: Sequence[_ParsedExternalFaultSpec],
) -> None:
    for spec in external_faults:
        cmd.extend(["--external-fault", spec.to_cli_arg()])


def _validate_int_bound(
    name: str,
    value: int | None,
    *,
    minimum: int,
    maximum: int | None = None,
) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")
    if maximum is not None and value > maximum:
        raise ValueError(f"{name} must be <= {maximum}, got {value}")


@dataclass(frozen=True, slots=True)
class _ParsedClockConfig:
    clock_initial_us: int | None
    clock_step_us: int | None

    @classmethod
    def parse(
        cls,
        clock_initial_us: int | None,
        clock_step_us: int | None,
        *,
        type_error: type[TypeError] | type[ValueError] = TypeError,
    ) -> _ParsedClockConfig:
        if clock_initial_us is not None:
            if isinstance(clock_initial_us, bool) or not isinstance(
                clock_initial_us, int
            ):
                raise type_error(
                    "clock_initial_us must be an int, "
                    f"got {type(clock_initial_us).__name__}"
                )
            if clock_initial_us < MIN_SIM_TIMESTAMP_MICROS:
                raise ValueError(
                    f"clock_initial_us must be >= {MIN_SIM_TIMESTAMP_MICROS}, "
                    f"got {clock_initial_us}"
                )
            if clock_initial_us > MAX_SIM_TIMESTAMP_MICROS:
                raise ValueError(
                    f"clock_initial_us must be <= {MAX_SIM_TIMESTAMP_MICROS}, "
                    f"got {clock_initial_us}"
                )

        if clock_step_us is not None:
            if isinstance(clock_step_us, bool) or not isinstance(clock_step_us, int):
                raise type_error(
                    f"clock_step_us must be an int, got {type(clock_step_us).__name__}"
                )
            if clock_step_us < 0:
                raise ValueError(f"clock_step_us must be >= 0, got {clock_step_us}")
            if clock_step_us > _MAX_U64:
                raise ValueError(
                    f"clock_step_us must be <= {_MAX_U64}, got {clock_step_us}"
                )

        return cls(clock_initial_us=clock_initial_us, clock_step_us=clock_step_us)

    def append_args(self, cmd: list[str]) -> None:
        if self.clock_initial_us is not None:
            cmd.extend(["--clock-initial-us", str(self.clock_initial_us)])
        if self.clock_step_us is not None:
            cmd.extend(["--clock-step-us", str(self.clock_step_us)])


def _validate_optional_tls_path(
    value: str | os.PathLike[str] | None,
    *,
    name: str,
) -> str | None:
    if value is None:
        return None
    raw = _validate_trace_path(value, name=name)
    if raw.startswith("-"):
        raise ValueError(f"{name} must not start with '-', got {raw!r}")
    return raw


@dataclass(frozen=True, slots=True)
class _ParsedTlsConfig:
    upstream_tls: UpstreamTlsMode | None
    upstream_ca_cert: str | None
    client_tls_cert: str | None
    client_tls_key: str | None

    @classmethod
    def parse(
        cls,
        *,
        upstream_tls: UpstreamTlsModeInput | None,
        upstream_ca_cert: str | os.PathLike[str] | None,
        client_tls_cert: str | os.PathLike[str] | None,
        client_tls_key: str | os.PathLike[str] | None,
    ) -> _ParsedTlsConfig:
        parsed_mode = (
            UpstreamTlsMode.coerce(upstream_tls) if upstream_tls is not None else None
        )
        ca_path = _validate_optional_tls_path(upstream_ca_cert, name="upstream_ca_cert")
        cert_path = _validate_optional_tls_path(client_tls_cert, name="client_tls_cert")
        key_path = _validate_optional_tls_path(client_tls_key, name="client_tls_key")

        if (cert_path is None) != (key_path is None):
            if cert_path is not None:
                raise ValueError("client_tls_cert requires client_tls_key")
            raise ValueError("client_tls_key requires client_tls_cert")

        if ca_path is not None and parsed_mode not in (
            UpstreamTlsMode.VERIFY_CA,
            UpstreamTlsMode.VERIFY_FULL,
        ):
            mode_label = parsed_mode.value if parsed_mode is not None else "unset"
            raise ValueError(
                f"upstream_ca_cert cannot be used when upstream_tls is {mode_label}"
            )

        return cls(
            upstream_tls=parsed_mode,
            upstream_ca_cert=ca_path,
            client_tls_cert=cert_path,
            client_tls_key=key_path,
        )

    def append_args(self, cmd: list[str]) -> None:
        if self.upstream_tls is not None:
            cmd.extend(["--upstream-tls", self.upstream_tls.value])
        if self.upstream_ca_cert is not None:
            cmd.extend(["--upstream-ca-cert", self.upstream_ca_cert])
        if self.client_tls_cert is not None:
            cmd.extend(["--client-tls-cert", self.client_tls_cert])
        if self.client_tls_key is not None:
            cmd.extend(["--client-tls-key", self.client_tls_key])


def _parse_enum_sequence(name: str, items: Sequence[Any], cls: Any) -> list[str]:
    if isinstance(items, (str, bytes)):
        raise TypeError(f"{name} must be a sequence of strings, not a raw str/bytes")
    return [cls.coerce(item).value for item in items]


def _parse_optional_fault_policy(fault_policy: FaultPolicyInput | None) -> str | None:
    if fault_policy is None:
        return None
    return FaultPolicy.coerce(fault_policy).value


def _parse_optional_attribution(
    attribution: AttributionModeInput | None,
) -> str | None:
    if attribution is None:
        return None
    return AttributionMode.coerce(attribution).value


def _validate_trace_path(trace_path: str | os.PathLike[str], *, name: str = "trace_path") -> str:
    if isinstance(trace_path, bytes):
        raise TypeError(f"{name} must be a str or PathLike[str], not bytes")
    raw = os.fspath(trace_path)
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError(f"{name} must not be empty")
    return raw


def _validate_optional_trace_out(trace_out: str | os.PathLike[str] | None) -> str | None:
    if trace_out is None:
        return None
    return _validate_trace_path(trace_out, name="trace_out")


def _format_worker_arg(worker: WorkerId | int | str) -> str:
    if isinstance(worker, bool):
        raise TypeError("workers entries must not be bool")
    if isinstance(worker, WorkerId):
        return str(worker.value)
    if isinstance(worker, int):
        return str(WorkerId.coerce(worker).value)
    if isinstance(worker, str):
        # Validate against the Rust CLI WorkerIdArg contract (`<u32>` or `w<u32>`),
        # while preserving the caller's canonical token on argv.
        WorkerId.parse_cli(worker)
        return worker
    raise TypeError(
        f"workers entries must be WorkerId, int, or str, got {type(worker).__name__}"
    )


def _format_fingerprint_arg(fingerprint: SqlFingerprint | str) -> str:
    if isinstance(fingerprint, SqlFingerprint):
        return fingerprint.value
    if not isinstance(fingerprint, str):
        raise TypeError(
            "fingerprints entries must be SqlFingerprint or str, "
            f"got {type(fingerprint).__name__}"
        )
    # Validate against the Rust CLI SqlFingerprint::from_str contract (optional 0x
    # prefix + 1..=16 ASCII hex digits fitting in u64) while preserving argv spelling.
    SqlFingerprint.parse_cli(fingerprint)
    return fingerprint


def _parse_fingerprints(fingerprints: Sequence[SqlFingerprint | str]) -> list[str]:
    if isinstance(fingerprints, (str, bytes)):
        raise TypeError("fingerprints must be a sequence of strings, not a raw str/bytes")
    return [_format_fingerprint_arg(fp) for fp in fingerprints]


def _start_cli_command(
    subcommand: str,
    *,
    upstream: PostgresEndpoint | str | None,
    binary: str | None,
) -> list[str]:
    cmd = [resolve_binary(binary), subcommand]
    if upstream is not None:
        cmd.extend(["--upstream", PostgresEndpoint.coerce(upstream).to_url()])
    return cmd


def _validate_optional_sql(name: str, value: str | None) -> str | None:
    if value is not None and not isinstance(value, str):
        raise TypeError(f"{name} must be a str or None, got {type(value).__name__}")
    return value


def _append_common_tail(
    cmd: list[str],
    *,
    setup_sql: str | None = None,
    reset_sql: str | None,
    trace_out: str | None,
    extra_args: Sequence[str],
) -> None:
    _validate_optional_sql("setup_sql", setup_sql)
    _validate_optional_sql("reset_sql", reset_sql)
    if setup_sql is not None:
        cmd.extend(["--setup-sql", setup_sql])
    if reset_sql is not None:
        cmd.extend(["--reset-sql", reset_sql])
    if trace_out is not None:
        cmd.extend(["--trace-out", trace_out])
    cmd.extend(extra_args)


_SENSITIVE_KV_RE = re.compile(r"\b(?:ssl)?password\s*=", re.IGNORECASE)
_REDACTED_VALUE_FLAGS = frozenset({"--setup-sql", "--reset-sql"})


def _redact_command(cmd: Sequence[str]) -> list[str]:
    sanitized: list[str] = []
    redact_next: str | None = None
    for arg in cmd:
        if redact_next == "url":
            sanitized.append(_redact_url_credentials(arg))
            redact_next = None
            continue
        if redact_next == "sql":
            sanitized.append("<redacted>")
            redact_next = None
            continue
        if arg == "--upstream":
            sanitized.append(arg)
            redact_next = "url"
            continue
        if arg.startswith("--upstream="):
            value = arg[len("--upstream=") :]
            sanitized.append(f"--upstream={_redact_url_credentials(value)}")
            continue
        if arg in _REDACTED_VALUE_FLAGS:
            sanitized.append(arg)
            redact_next = "sql"
            continue
        matched_sql_flag = next(
            (flag for flag in _REDACTED_VALUE_FLAGS if arg.startswith(f"{flag}=")),
            None,
        )
        if matched_sql_flag is not None:
            sanitized.append(f"{matched_sql_flag}=<redacted>")
            continue
        if "://" in arg or _SENSITIVE_KV_RE.search(arg) is not None:
            sanitized.append(_redact_url_credentials(arg))
            continue
        sanitized.append(arg)
    return sanitized


_PROCESS_GROUP_POLL_INTERVAL_SECONDS: Final[float] = 0.02
_EMBEDDED_URL_WRAPPER_CHARS: Final[str] = "\"'<>)]}`"
_PG_URL_SCHEMES: Final[tuple[str, str]] = ("postgresql://", "postgres://")

_ACTIVE_PGIDS_LOCK = threading.Lock()
_ACTIVE_PGIDS: set[int] = set()
_ATEXIT_REGISTERED = False


def _cleanup_active_process_groups() -> None:
    with _ACTIVE_PGIDS_LOCK:
        pgids = list(_ACTIVE_PGIDS)
        _ACTIVE_PGIDS.clear()
    for pgid in pgids:
        _reap_process_group_sync(pgid, None, grace=0.25)


def _register_process_group(pgid: int) -> None:
    global _ATEXIT_REGISTERED
    if os.name != "posix" or pgid <= 0:
        return
    with _ACTIVE_PGIDS_LOCK:
        if not _ATEXIT_REGISTERED:
            atexit.register(_cleanup_active_process_groups)
            _ATEXIT_REGISTERED = True
        _ACTIVE_PGIDS.add(pgid)


def _unregister_process_group(pgid: int) -> None:
    if os.name != "posix" or pgid <= 0:
        return
    with _ACTIVE_PGIDS_LOCK:
        _ACTIVE_PGIDS.discard(pgid)


class _ProcessHandle(Protocol):
    @property
    def pid(self) -> int: ...
    def terminate(self) -> None: ...
    def kill(self) -> None: ...


def _is_process_group_alive(pgid: int) -> bool:
    if os.name != "posix" or pgid <= 0:
        return False
    try:
        os.killpg(pgid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True


def _signal_pgid(pgid: int, sig: int) -> bool:
    if os.name != "posix" or pgid <= 0:
        return False
    try:
        os.killpg(pgid, sig)
        return True
    except (ProcessLookupError, PermissionError):
        return False


def _signal_process_group(proc: _ProcessHandle, sig: int) -> None:
    if _signal_pgid(proc.pid, sig):
        return
    try:
        if sig == signal.SIGKILL:
            proc.kill()
        else:
            proc.terminate()
    except ProcessLookupError:
        pass


def _wait_leader_without_reap_sync(proc: subprocess.Popen[Any], timeout: float) -> bool:
    if (
        os.name == "posix"
        and isinstance(proc, subprocess.Popen)
        and hasattr(os, "waitid")
        and hasattr(os, "WNOWAIT")
        and hasattr(os, "WEXITED")
    ):
        deadline = time.monotonic() + max(0.0, timeout)
        while True:
            try:
                res = os.waitid(os.P_PID, proc.pid, os.WEXITED | os.WNOWAIT | os.WNOHANG)
                if res is not None:
                    return True
            except ChildProcessError:
                return True
            except (OSError, ValueError, NotImplementedError):
                break
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                return False
            time.sleep(min(_PROCESS_GROUP_POLL_INTERVAL_SECONDS, remaining))

    try:
        proc.wait(timeout=max(0.0, timeout))
        return True
    except subprocess.TimeoutExpired:
        return False


def _reap_process_group_sync(
    pgid: int,
    proc: subprocess.Popen[Any] | None = None,
    *,
    grace: float = DEFAULT_TERMINATE_GRACE_SECONDS,
) -> None:
    try:
        if os.name != "posix":
            if proc is not None and proc.poll() is None:
                _signal_process_group(proc, signal.SIGTERM)
                try:
                    proc.wait(timeout=grace)
                    return
                except subprocess.TimeoutExpired:
                    pass
                _signal_process_group(proc, signal.SIGKILL)
                try:
                    proc.wait(timeout=grace)
                except subprocess.TimeoutExpired:
                    pass
            return

        if _is_process_group_alive(pgid):
            if not _signal_pgid(pgid, signal.SIGTERM) and proc is not None:
                try:
                    proc.terminate()
                except ProcessLookupError:
                    pass
            deadline = time.monotonic() + max(0.0, grace)
            while _is_process_group_alive(pgid):
                if proc is not None:
                    proc.poll()
                if not _is_process_group_alive(pgid):
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                time.sleep(min(_PROCESS_GROUP_POLL_INTERVAL_SECONDS, remaining))

            if _is_process_group_alive(pgid):
                if not _signal_pgid(pgid, signal.SIGKILL) and proc is not None:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass

        if proc is not None and proc.poll() is None:
            try:
                proc.wait(timeout=max(0.0, grace))
            except subprocess.TimeoutExpired:
                pass
    finally:
        _unregister_process_group(pgid)


def _terminate_process_group(proc: subprocess.Popen[Any]) -> None:
    _reap_process_group_sync(proc.pid, proc)


def _match_pg_url_scheme_len(text: str, idx: int) -> int | None:
    for scheme in _PG_URL_SCHEMES:
        end = idx + len(scheme)
        if end <= len(text) and text[idx:end].lower() == scheme:
            return len(scheme)
    return None


def _find_embedded_url_end(text: str, start: int, scheme_len: int) -> int:
    n = len(text)
    stop_end = start + scheme_len
    while (
        stop_end < n
        and not text[stop_end].isspace()
        and text[stop_end] not in _EMBEDDED_URL_WRAPPER_CHARS
    ):
        stop_end += 1

    ws_end = stop_end
    while ws_end < n and not text[ws_end].isspace():
        ws_end += 1

    end = stop_end
    if stop_end < ws_end:
        tail = text[stop_end:ws_end]
        head = text[start + scheme_len : stop_end]
        if "@" in tail:
            before_at, after_at = tail.rsplit("@", 1)
            if _after_looks_like_host_target(after_at) or (
                "@" not in head and ":" in head and "=" not in before_at
            ):
                end = ws_end
                while end > stop_end and text[end - 1] in _EMBEDDED_URL_WRAPPER_CHARS:
                    end -= 1
    return end


def _redact_embedded_urls(text: str) -> str:
    out: list[str] = []
    idx = 0
    n = len(text)
    while idx < n:
        at_boundary = idx == 0 or not (text[idx - 1].isascii() and text[idx - 1].isalnum())
        scheme_len = _match_pg_url_scheme_len(text, idx) if at_boundary else None
        if scheme_len is not None:
            end = _find_embedded_url_end(text, idx, scheme_len)
            out.append(_redact_url_credentials(text[idx:end]))
            idx = end
            continue
        out.append(text[idx])
        idx += 1
    return "".join(out)


def _redact_tail_credentials(text: str) -> str:
    urls_redacted = _redact_embedded_urls(text)
    kv_redacted = _redact_kv_credentials(urls_redacted)
    if "@" not in kv_redacted or ":" not in kv_redacted:
        return kv_redacted
    parts = re.split(r"(\s+)", kv_redacted)
    for idx in range(0, len(parts), 2):
        part = parts[idx]
        if "://" not in part and "@" in part and ":" in part:
            parts[idx] = _redact_schemeless_token(part)
    return "".join(parts)


def _decode_stderr_tail(raw_stderr: str | bytes | None) -> str:
    if isinstance(raw_stderr, bytes):
        decoded = raw_stderr.decode("utf-8", errors="replace").strip()
    elif isinstance(raw_stderr, str):
        decoded = raw_stderr.strip()
    else:
        return ""
    return _redact_tail_credentials(decoded)[-400:]


def _run_cli_json(
    cmd: Sequence[str],
    *,
    env: Mapping[str, str] | None,
    cwd: str | os.PathLike[str] | None,
    timeout: float,
) -> tuple[int, dict[str, Any], str]:
    child_env: dict[str, str] | None = None
    if env is not None:
        child_env = dict(os.environ)
        child_env.update(env)
    child_cwd = os.fspath(cwd) if cwd is not None else None
    try:
        proc = subprocess.Popen(
            list(cmd),
            env=child_env,
            cwd=child_cwd,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            start_new_session=(os.name == "posix"),
        )
    except OSError as exc:
        raise SidecarError(
            f"failed to execute pgsim binary {cmd[0]!r}: {exc}",
        ) from exc

    _register_process_group(proc.pid)
    try:
        stdout_text, stderr_text = proc.communicate(timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        _terminate_process_group(proc)
        raw_stderr: str | bytes | None = exc.stderr
        try:
            _, drained_stderr = proc.communicate(timeout=DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS)
            if drained_stderr:
                raw_stderr = drained_stderr
        except subprocess.TimeoutExpired as drain_exc:
            if drain_exc.stderr:
                raw_stderr = drain_exc.stderr
            if proc.stdout is not None:
                try:
                    proc.stdout.close()
                except OSError:
                    pass
            if proc.stderr is not None:
                try:
                    proc.stderr.close()
                except OSError:
                    pass
        err_tail = _decode_stderr_tail(raw_stderr)
        safe_cmd = " ".join(_redact_command(cmd))
        raise SidecarError(
            f"pgsim command timed out after {timeout}s: {safe_cmd}",
            stderr=err_tail,
        ) from exc
    finally:
        _terminate_process_group(proc)

    stderr_text = stderr_text or ""
    stdout_text = stdout_text or ""
    redacted_stderr = _redact_tail_credentials(stderr_text)
    try:
        parsed = json.loads(stdout_text)
    except json.JSONDecodeError as exc:
        stderr_tail = redacted_stderr.strip()[-400:]
        stdout_tail = _redact_tail_credentials(stdout_text.strip())[-400:]
        raise SidecarProtocolError(
            f"pgsim returned invalid JSON (exit={proc.returncode}): {exc}; "
            f"stdout={stdout_tail!r}; stderr={stderr_tail!r}",
            stderr=redacted_stderr,
        ) from exc

    if not isinstance(parsed, dict):
        raise SidecarProtocolError(
            f"pgsim JSON output must be an object, got {type(parsed).__name__}",
            stderr=redacted_stderr,
        )

    return proc.returncode, parsed, stderr_text


def _validate_timeout_arg(timeout: float) -> float:
    return _validate_timeout(timeout)
