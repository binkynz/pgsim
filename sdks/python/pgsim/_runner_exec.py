"""CLI argument validation, argv assembly, and subprocess execution for runners."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Mapping, Sequence
from typing import Any

from ._protocol import _validate_timeout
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


def _append_common_tail(
    cmd: list[str],
    *,
    reset_sql: str | None,
    trace_out: str | None,
    extra_args: Sequence[str],
) -> None:
    if reset_sql is not None:
        cmd.extend(["--reset-sql", reset_sql])
    if trace_out is not None:
        cmd.extend(["--trace-out", trace_out])
    cmd.extend(extra_args)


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
        proc = subprocess.run(
            list(cmd),
            env=child_env,
            cwd=child_cwd,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raw_stderr = exc.stderr
        if isinstance(raw_stderr, bytes):
            err_tail = raw_stderr.decode("utf-8", errors="replace").strip()[-400:]
        elif isinstance(raw_stderr, str):
            err_tail = raw_stderr.strip()[-400:]
        else:
            err_tail = ""
        raise SidecarError(
            f"pgsim command timed out after {timeout}s: {' '.join(cmd)}",
            stderr=err_tail,
        ) from exc
    except OSError as exc:
        raise SidecarError(
            f"failed to execute pgsim binary {cmd[0]!r}: {exc}",
        ) from exc

    stderr_text = proc.stderr or ""
    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        stderr_tail = stderr_text.strip()[-400:]
        stdout_tail = (proc.stdout or "").strip()[-400:]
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
