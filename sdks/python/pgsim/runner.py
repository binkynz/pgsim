"""Zero-dependency typed runners for ``pgsim explore`` and ``pgsim sweep``."""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Any

from ._protocol import FaultPolicy
from .binary import resolve_binary
from .types import PostgresEndpoint, WorkerId

__all__ = [
    "ExploreResult",
    "SweepResult",
    "explore",
    "sweep",
]


@dataclass(frozen=True, slots=True)
class ExploreResult:
    """Typed result parsed from ``pgsim explore --json``."""

    ok: bool
    outcome: str
    runs_executed: int
    pruned_branches: int | None
    diverged_branches: int | None
    reason: str | None
    trace_out: str | None
    returncode: int
    raw: dict[str, Any]


@dataclass(frozen=True, slots=True)
class SweepResult:
    """Typed result parsed from ``pgsim sweep --json``."""

    ok: bool
    outcome: str
    faults_tested: int
    reason: str | None
    fault: str | None
    trace_out: str | None
    returncode: int
    raw: dict[str, Any]


_VALID_EXPLORE_STATUSES = frozenset({"all_passed", "failure_found"})
_VALID_SWEEP_STATUSES = frozenset({"all_passed", "baseline_failed", "failure_found"})


def _validate_command(command: Sequence[str]) -> list[str]:
    if isinstance(command, (str, bytes)):
        raise TypeError("command must be a sequence of strings, not a raw str/bytes")
    items = [str(part) for part in command]
    if not items:
        raise ValueError("command must not be empty")
    if any(not part for part in items):
        raise ValueError("command entries must not be empty")
    return items


def _validate_int_bound(name: str, value: int | None, *, minimum: int) -> None:
    if value is None:
        return
    if isinstance(value, bool) or not isinstance(value, int):
        raise TypeError(f"{name} must be an int, got {type(value).__name__}")
    if value < minimum:
        raise ValueError(f"{name} must be >= {minimum}, got {value}")


def _validate_timeout(timeout: float) -> None:
    if isinstance(timeout, bool) or not isinstance(timeout, (int, float)):
        raise TypeError(f"timeout must be a number, got {type(timeout).__name__}")
    if timeout <= 0:
        raise ValueError(f"timeout must be > 0, got {timeout}")


def _validate_non_empty_strings(name: str, items: Sequence[str]) -> None:
    for item in items:
        if not isinstance(item, str) or not item:
            raise ValueError(f"{name} entries must be non-empty strings")


def _optional_str(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _optional_int(value: object) -> int | None:
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _extract_reason(payload: Mapping[str, Any]) -> str | None:
    reason = _optional_str(payload.get("reason"))
    if reason is not None:
        return reason
    err = payload.get("error")
    if isinstance(err, Mapping):
        return _optional_str(err.get("message"))
    return None


def _format_fault(raw: object) -> str | None:
    if raw is None:
        return None
    if isinstance(raw, str):
        return raw
    if (
        isinstance(raw, Mapping)
        and "worker" in raw
        and "site_index" in raw
        and "kind" in raw
    ):
        return f"w{raw['worker']}@{raw['site_index']}:{raw['kind']}"
    return json.dumps(raw, sort_keys=True)


def _validate_envelope(
    payload: Mapping[str, Any],
    *,
    expected_command: str,
    valid_statuses: frozenset[str],
    returncode: int,
) -> tuple[str, str]:
    schema_version = _optional_int(payload.get("schema_version"))
    if schema_version != 1:
        raise RuntimeError(
            f"pgsim {expected_command}: missing or unsupported schema_version "
            f"(got {payload.get('schema_version')!r}, expected 1)"
        )
    command = _optional_str(payload.get("command"))
    if command != expected_command:
        raise RuntimeError(
            f"pgsim {expected_command}: unexpected command field {payload.get('command')!r}"
        )
    outcome = _optional_str(payload.get("outcome"))
    if not outcome:
        raise RuntimeError(f"pgsim {expected_command}: missing outcome field in JSON output")
    if outcome == "error":
        err = payload.get("error")
        if isinstance(err, Mapping):
            code = _optional_str(err.get("code"))
            message = _optional_str(err.get("message"))
            if code and message:
                raise RuntimeError(f"pgsim {expected_command} error ({code}): {message}")
            if code:
                raise RuntimeError(f"pgsim {expected_command} error ({code})")
            if message:
                raise RuntimeError(f"pgsim {expected_command} error: {message}")
        raise RuntimeError(f"pgsim {expected_command} returned error envelope (exit={returncode})")
    status = _optional_str(payload.get("status"))
    if status not in valid_statuses:
        raise RuntimeError(
            f"pgsim {expected_command}: unexpected status {payload.get('status')!r}"
        )
    return outcome, status


def _run_cli_json(
    cmd: Sequence[str],
    *,
    env: Mapping[str, str] | None,
    timeout: float,
) -> tuple[int, dict[str, Any]]:
    child_env: dict[str, str] | None = None
    if env is not None:
        child_env = dict(os.environ)
        child_env.update(env)
    try:
        proc = subprocess.run(
            list(cmd),
            env=child_env,
            capture_output=True,
            text=True,
            timeout=timeout,
            check=False,
        )
    except subprocess.TimeoutExpired as exc:
        raise RuntimeError(
            f"pgsim command timed out after {timeout}s: {' '.join(cmd)}"
        ) from exc
    except OSError as exc:
        raise RuntimeError(f"failed to execute pgsim binary {cmd[0]!r}: {exc}") from exc

    try:
        parsed = json.loads(proc.stdout)
    except json.JSONDecodeError as exc:
        stderr_tail = (proc.stderr or "").strip()[-400:]
        stdout_tail = (proc.stdout or "").strip()[-400:]
        raise RuntimeError(
            f"pgsim returned invalid JSON (exit={proc.returncode}): {exc}; "
            f"stdout={stdout_tail!r}; stderr={stderr_tail!r}"
        ) from exc

    if not isinstance(parsed, dict):
        raise RuntimeError(
            f"pgsim JSON output must be an object, got {type(parsed).__name__}"
        )

    return proc.returncode, parsed


def explore(
    command: Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    reset_sql: str | None = None,
    max_choice_runs: int | None = None,
    max_choice_depth: int | None = None,
    max_dpor_runs: int | None = None,
    max_preemptions: int | None = None,
    max_steps: int | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = 120.0,
) -> ExploreResult:
    """Run ``pgsim explore --json`` and return a typed :class:`ExploreResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON output) are returned with ``ok=False``. Raises
    ``RuntimeError`` on spawn failure, timeout, CLI error envelopes, or malformed JSON output.
    """
    harness_cmd = _validate_command(command)
    _validate_timeout(timeout)
    _validate_int_bound("max_choice_runs", max_choice_runs, minimum=1)
    _validate_int_bound("max_choice_depth", max_choice_depth, minimum=0)
    _validate_int_bound("max_dpor_runs", max_dpor_runs, minimum=1)
    _validate_int_bound("max_preemptions", max_preemptions, minimum=0)
    _validate_int_bound("max_steps", max_steps, minimum=1)
    upstream_url = PostgresEndpoint.coerce(upstream).to_url()
    cmd = [resolve_binary(binary), "explore", "--upstream", upstream_url]

    if reset_sql is not None:
        cmd.extend(["--reset-sql", reset_sql])
    if max_choice_runs is not None:
        cmd.extend(["--max-choice-runs", str(max_choice_runs)])
    if max_choice_depth is not None:
        cmd.extend(["--max-choice-depth", str(max_choice_depth)])
    if max_dpor_runs is not None:
        cmd.extend(["--max-dpor-runs", str(max_dpor_runs)])
    if max_preemptions is not None:
        cmd.extend(["--max-preemptions", str(max_preemptions)])
    if max_steps is not None:
        cmd.extend(["--max-steps", str(max_steps)])
    if trace_out is not None:
        cmd.extend(["--trace-out", os.fspath(trace_out)])

    cmd.extend(["--json", "--", *harness_cmd])

    returncode, payload = _run_cli_json(cmd, env=env, timeout=timeout)
    outcome, status = _validate_envelope(
        payload,
        expected_command="explore",
        valid_statuses=_VALID_EXPLORE_STATUSES,
        returncode=returncode,
    )
    runs_executed = _optional_int(payload.get("runs_executed")) or 0

    return ExploreResult(
        ok=(returncode == 0 and outcome == "all_passed" and status == "all_passed"),
        outcome=outcome,
        runs_executed=runs_executed,
        pruned_branches=_optional_int(payload.get("pruned_branches")),
        diverged_branches=_optional_int(payload.get("diverged_branches")),
        reason=_extract_reason(payload),
        trace_out=_optional_str(payload.get("trace_out")),
        returncode=returncode,
        raw=payload,
    )


def sweep(
    command: Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    fault_kinds: Sequence[str] = (),
    site_kinds: Sequence[str] = (),
    workers: Sequence[WorkerId | int | str] = (),
    fingerprints: Sequence[str] = (),
    fault_policy: FaultPolicy | None = None,
    include_tx_control: bool = False,
    max_faults: int | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    timeout: float = 120.0,
) -> SweepResult:
    """Run ``pgsim sweep --json`` and return a typed :class:`SweepResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON output) are returned with ``ok=False``. Raises
    ``RuntimeError`` on spawn failure, timeout, CLI error envelopes, or malformed JSON output.
    """
    harness_cmd = _validate_command(command)
    _validate_timeout(timeout)
    _validate_non_empty_strings("fault_kinds", fault_kinds)
    _validate_non_empty_strings("site_kinds", site_kinds)
    _validate_non_empty_strings("fingerprints", fingerprints)
    _validate_int_bound("max_faults", max_faults, minimum=0)
    if fault_policy is not None and fault_policy not in ("strict", "permissive"):
        raise ValueError(
            f"invalid fault_policy {fault_policy!r}: expected 'strict' or 'permissive'"
        )
    upstream_url = PostgresEndpoint.coerce(upstream).to_url()
    cmd = [resolve_binary(binary), "sweep", "--upstream", upstream_url]

    for kind in fault_kinds:
        cmd.extend(["--fault-kind", kind])
    for site_kind in site_kinds:
        cmd.extend(["--site-kind", site_kind])
    for worker in workers:
        token = str(worker.value) if isinstance(worker, WorkerId) else str(worker)
        cmd.extend(["--worker", token])
    for fingerprint in fingerprints:
        cmd.extend(["--fingerprint", fingerprint])
    if fault_policy is not None:
        cmd.extend(["--fault-policy", fault_policy])
    if include_tx_control:
        cmd.append("--include-tx-control")
    if max_faults is not None:
        cmd.extend(["--max-faults", str(max_faults)])
    if reset_sql is not None:
        cmd.extend(["--reset-sql", reset_sql])
    if trace_out is not None:
        cmd.extend(["--trace-out", os.fspath(trace_out)])

    cmd.extend(["--json", "--", *harness_cmd])

    returncode, payload = _run_cli_json(cmd, env=env, timeout=timeout)
    outcome, status = _validate_envelope(
        payload,
        expected_command="sweep",
        valid_statuses=_VALID_SWEEP_STATUSES,
        returncode=returncode,
    )
    faults_tested = _optional_int(payload.get("faults_tested")) or 0

    return SweepResult(
        ok=(returncode == 0 and outcome == "all_passed" and status == "all_passed"),
        outcome=outcome,
        faults_tested=faults_tested,
        reason=_extract_reason(payload),
        fault=_format_fault(payload.get("fault")),
        trace_out=_optional_str(payload.get("trace_out")),
        returncode=returncode,
        raw=payload,
    )
