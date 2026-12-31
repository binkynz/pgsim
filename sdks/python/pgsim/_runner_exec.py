"""CLI argument validation, argv assembly, and subprocess execution for runners."""

from __future__ import annotations

import json
import os
import re
import signal
import subprocess
from collections.abc import Mapping, Sequence
from typing import Any

from ._protocol import (
    DEFAULT_STDIO_JOIN_TIMEOUT_SECONDS,
    DEFAULT_TERMINATE_GRACE_SECONDS,
    _validate_timeout,
)
from .binary import resolve_binary
from .errors import SidecarError, SidecarProtocolError
from .types import (
    FaultKind,
    FaultPolicy,
    FaultPolicyInput,
    PostgresEndpoint,
    SqlFingerprint,
    WorkerId,
    _CANONICAL_UINT_RE,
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


def _parse_enum_sequence(name: str, items: Sequence[Any], cls: Any) -> list[str]:
    if isinstance(items, (str, bytes)):
        raise TypeError(f"{name} must be a sequence of strings, not a raw str/bytes")
    return [cls.coerce(item).value for item in items]


def _parse_optional_fault_policy(fault_policy: FaultPolicyInput | None) -> str | None:
    if fault_policy is None:
        return None
    return FaultPolicy.coerce(fault_policy).value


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
    upstream: PostgresEndpoint | str,
    binary: str | None,
) -> list[str]:
    upstream_url = PostgresEndpoint.coerce(upstream).to_url()
    return [resolve_binary(binary), subcommand, "--upstream", upstream_url]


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


def _terminate_process_group(proc: subprocess.Popen[str]) -> None:
    def _send_signal(sig: int) -> None:
        if os.name == "posix":
            try:
                os.killpg(proc.pid, sig)
                return
            except (ProcessLookupError, PermissionError):
                pass
        try:
            if sig == signal.SIGKILL:
                proc.kill()
            else:
                proc.terminate()
        except ProcessLookupError:
            pass

    if proc.poll() is not None:
        return
    _send_signal(signal.SIGTERM)
    try:
        proc.wait(timeout=DEFAULT_TERMINATE_GRACE_SECONDS)
        return
    except subprocess.TimeoutExpired:
        pass
    _send_signal(signal.SIGKILL)
    try:
        proc.wait(timeout=DEFAULT_TERMINATE_GRACE_SECONDS)
    except subprocess.TimeoutExpired:
        pass


def _decode_stderr_tail(raw_stderr: str | bytes | None) -> str:
    if isinstance(raw_stderr, bytes):
        return raw_stderr.decode("utf-8", errors="replace").strip()[-400:]
    if isinstance(raw_stderr, str):
        return raw_stderr.strip()[-400:]
    return ""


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
    except BaseException:
        _terminate_process_group(proc)
        raise

    stderr_text = stderr_text or ""
    stdout_text = stdout_text or ""
    try:
        parsed = json.loads(stdout_text)
    except json.JSONDecodeError as exc:
        stderr_tail = stderr_text.strip()[-400:]
        stdout_tail = stdout_text.strip()[-400:]
        raise SidecarProtocolError(
            f"pgsim returned invalid JSON (exit={proc.returncode}): {exc}; "
            f"stdout={stdout_tail!r}; stderr={stderr_tail!r}",
            stderr=stderr_text,
        ) from exc

    if not isinstance(parsed, dict):
        raise SidecarProtocolError(
            f"pgsim JSON output must be an object, got {type(parsed).__name__}",
            stderr=stderr_text,
        )

    return proc.returncode, parsed, stderr_text


def _validate_timeout_arg(timeout: float) -> float:
    return _validate_timeout(timeout)
