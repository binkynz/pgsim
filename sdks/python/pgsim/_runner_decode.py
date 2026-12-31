"""Strict JSON decoders for ``pgsim`` CLI runner v1 nested envelopes and DTOs."""

from __future__ import annotations

from collections.abc import Mapping
from types import MappingProxyType
from typing import Any, Final

from ._protocol import CLI_SCHEMA_VERSION
from ._runner_types import (
    ChoiceDecision,
    EvolutionInput,
    NextCommands,
    PreemptionPoint,
    ScheduledFault,
    ShrunkSummary,
    TriggeredFault,
    VerifyEntryResult,
    VerifyResult,
    _CANONICAL_UINT_KEY_RE,
    _MAX_I32,
    _MAX_U32,
    _MIN_I32,
    _VALID_SHRINK_OUTCOMES,
    _VALID_VERIFY_OUTCOMES,
    _validate_verify_invariants,
)
from .errors import ProtocolMismatchError, SidecarError, SidecarProtocolError
from .types import (
    FaultKind,
    IsolationLevel,
    MAX_WORKER_ID,
    SiteKind,
    SqlFingerprint,
    VerifyTraceStatus,
)

_SCHEDULED_FAULT_KEYS: Final[frozenset[str]] = frozenset({"worker", "site_index", "kind"})
_TRIGGERED_FAULT_KEYS: Final[frozenset[str]] = frozenset(
    {"worker", "site_index", "kind", "site_kind", "sql_fingerprint", "isolation"}
)
_CHOICE_DECISION_KEYS: Final[frozenset[str]] = frozenset(
    {"index", "worker", "domain_len", "value"}
)
_PREEMPTION_POINT_KEYS: Final[frozenset[str]] = frozenset({"step", "next_worker"})
_NEXT_COMMANDS_KEYS: Final[frozenset[str]] = frozenset({"inspect", "replay", "shrink"})
_SHRUNK_REPRODUCED_KEYS: Final[frozenset[str]] = frozenset(
    {
        "outcome",
        "initial_size",
        "final_size",
        "evaluations",
        "workers",
        "faults",
        "preemptions",
        "choices",
    }
)
_SHRUNK_NOT_REPRODUCED_KEYS: Final[frozenset[str]] = frozenset(
    {"outcome", "initial_size", "evaluations"}
)
_EVOLUTION_INPUT_KEYS: Final[frozenset[str]] = frozenset(
    {
        "seed",
        "max_preemptions",
        "yield_budget",
        "faults",
        "choice_prefix",
        "preemption_overrides",
    }
)
_VERIFY_ENTRY_KEYS: Final[frozenset[str]] = frozenset(
    {
        "name",
        "path",
        "status",
        "duration_ms",
        "reason",
        "observed_site_count",
        "faults_fired",
        "deadlocks",
        "choices",
        "coverage_features",
        "harness_stdout_tail",
        "harness_stderr_tail",
        "harness_exit_code",
    }
)


def _is_non_bool_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _require_int(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
    minimum: int = 0,
    maximum: int | None = None,
) -> int:
    value = mapping.get(field)
    if not _is_non_bool_int(value) or not isinstance(value, int):
        raise SidecarProtocolError(
            f"{context}: expected integer for {field!r}, got {value!r}",
            stderr=stderr,
        )
    if value < minimum:
        raise SidecarProtocolError(
            f"{context}: field {field!r} must be >= {minimum}, got {value}",
            stderr=stderr,
        )
    if maximum is not None and value > maximum:
        raise SidecarProtocolError(
            f"{context}: field {field!r} must be <= {maximum}, got {value}",
            stderr=stderr,
        )
    return value


def _assert_no_unknown_keys(
    mapping: Mapping[str, Any],
    allowed: frozenset[str],
    context: str,
    *,
    stderr: str,
) -> None:
    for key in mapping:
        if key not in allowed:
            raise SidecarProtocolError(
                f"{context}: unexpected field {key!r}",
                stderr=stderr,
            )


def _optional_int_field(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
    minimum: int | None = None,
    maximum: int | None = None,
) -> int | None:
    if field not in mapping:
        return None
    value = mapping[field]
    if not _is_non_bool_int(value) or not isinstance(value, int):
        raise SidecarProtocolError(
            f"{context}: expected integer for {field!r}, got {value!r}",
            stderr=stderr,
        )
    if minimum is not None and value < minimum:
        raise SidecarProtocolError(
            f"{context}: field {field!r} must be >= {minimum}, got {value}",
            stderr=stderr,
        )
    if maximum is not None and value > maximum:
        raise SidecarProtocolError(
            f"{context}: field {field!r} must be <= {maximum}, got {value}",
            stderr=stderr,
        )
    return value


def _require_str(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
    non_empty: bool = False,
    non_blank: bool = False,
) -> str:
    value = mapping.get(field)
    if (
        not isinstance(value, str)
        or (non_empty and not value)
        or (non_blank and not value.strip())
    ):
        qualifier = "non-blank " if non_blank else ("non-empty " if non_empty else "")
        raise SidecarProtocolError(
            f"{context}: expected {qualifier}string for {field!r}, got {value!r}",
            stderr=stderr,
        )
    return value


def _optional_str_field(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
    non_empty: bool = False,
) -> str | None:
    if field not in mapping:
        return None
    value = mapping[field]
    if not isinstance(value, str) or (non_empty and not value):
        raise SidecarProtocolError(
            f"{context}: expected {'non-empty ' if non_empty else ''}string for {field!r}, "
            f"got {value!r}",
            stderr=stderr,
        )
    return value


def _require_parsed(
    mapping: Mapping[str, Any],
    field: str,
    parser: Any,
    context: str,
    *,
    stderr: str,
) -> Any:
    raw = _require_str(mapping, field, context, stderr=stderr, non_empty=True)
    try:
        return parser(raw)
    except ValueError as exc:
        raise SidecarProtocolError(f"{context}: {exc}", stderr=stderr) from exc


def _optional_parsed(
    mapping: Mapping[str, Any],
    field: str,
    parser: Any,
    context: str,
    *,
    stderr: str,
) -> Any | None:
    raw = _optional_str_field(mapping, field, context, stderr=stderr, non_empty=True)
    if raw is None:
        return None
    try:
        return parser(raw)
    except ValueError as exc:
        raise SidecarProtocolError(f"{context}: {exc}", stderr=stderr) from exc


def _parse_scheduled_fault(raw: object, context: str, *, stderr: str) -> ScheduledFault:
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    _assert_no_unknown_keys(raw, _SCHEDULED_FAULT_KEYS, context, stderr=stderr)
    worker = _require_int(raw, "worker", context, stderr=stderr, minimum=0, maximum=MAX_WORKER_ID)
    site_index = _require_int(raw, "site_index", context, stderr=stderr, minimum=0)
    kind = _require_parsed(raw, "kind", FaultKind.parse, context, stderr=stderr)
    return ScheduledFault(worker=worker, site_index=site_index, kind=kind)


def _parse_scheduled_faults(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
) -> tuple[ScheduledFault, ...]:
    raw = mapping.get(field)
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for {field!r}, got {type(raw).__name__}",
            stderr=stderr,
        )
    return tuple(
        _parse_scheduled_fault(item, f"{context}.{field}[{idx}]", stderr=stderr)
        for idx, item in enumerate(raw)
    )


def _parse_triggered_fault(raw: object, context: str, *, stderr: str) -> TriggeredFault:
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    _assert_no_unknown_keys(raw, _TRIGGERED_FAULT_KEYS, context, stderr=stderr)
    worker = _require_int(raw, "worker", context, stderr=stderr, minimum=0, maximum=MAX_WORKER_ID)
    site_index = _require_int(raw, "site_index", context, stderr=stderr, minimum=0)
    kind = _require_parsed(raw, "kind", FaultKind.parse, context, stderr=stderr)
    site_kind = _optional_parsed(raw, "site_kind", SiteKind.parse, context, stderr=stderr)
    sql_fp = _optional_parsed(raw, "sql_fingerprint", SqlFingerprint.parse, context, stderr=stderr)
    isolation = _optional_parsed(raw, "isolation", IsolationLevel.parse, context, stderr=stderr)
    return TriggeredFault(
        worker=worker,
        site_index=site_index,
        kind=kind,
        site_kind=site_kind,
        sql_fingerprint=sql_fp.value if sql_fp is not None else None,
        isolation=isolation,
    )


def _parse_choice_decisions(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
) -> tuple[ChoiceDecision, ...]:
    raw = mapping.get(field)
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for {field!r}, got {type(raw).__name__}",
            stderr=stderr,
        )
    decisions: list[ChoiceDecision] = []
    for idx, item in enumerate(raw):
        item_ctx = f"{context}.{field}[{idx}]"
        if not isinstance(item, Mapping):
            raise SidecarProtocolError(
                f"{item_ctx}: expected object, got {type(item).__name__}",
                stderr=stderr,
            )
        _assert_no_unknown_keys(item, _CHOICE_DECISION_KEYS, item_ctx, stderr=stderr)
        domain_len = _require_int(item, "domain_len", item_ctx, stderr=stderr, minimum=1)
        value = _require_int(item, "value", item_ctx, stderr=stderr, minimum=0)
        if value >= domain_len:
            raise SidecarProtocolError(
                f"{item_ctx}: value ({value}) must be < domain_len ({domain_len})",
                stderr=stderr,
            )
        decisions.append(
            ChoiceDecision(
                index=_require_int(item, "index", item_ctx, stderr=stderr, minimum=0),
                worker=_require_int(
                    item, "worker", item_ctx, stderr=stderr, minimum=0, maximum=MAX_WORKER_ID
                ),
                domain_len=domain_len,
                value=value,
            )
        )
    return tuple(decisions)


def _parse_preemptions(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
) -> tuple[PreemptionPoint, ...]:
    raw = mapping.get(field)
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for {field!r}, got {type(raw).__name__}",
            stderr=stderr,
        )
    points: list[PreemptionPoint] = []
    for idx, item in enumerate(raw):
        item_ctx = f"{context}.{field}[{idx}]"
        if not isinstance(item, Mapping):
            raise SidecarProtocolError(
                f"{item_ctx}: expected object, got {type(item).__name__}",
                stderr=stderr,
            )
        _assert_no_unknown_keys(item, _PREEMPTION_POINT_KEYS, item_ctx, stderr=stderr)
        points.append(
            PreemptionPoint(
                step=_require_int(item, "step", item_ctx, stderr=stderr, minimum=0),
                next_worker=_require_int(
                    item,
                    "next_worker",
                    item_ctx,
                    stderr=stderr,
                    minimum=0,
                    maximum=MAX_WORKER_ID,
                ),
            )
        )
    return tuple(points)


def _parse_workers(
    mapping: Mapping[str, Any],
    field: str,
    context: str,
    *,
    stderr: str,
) -> tuple[int, ...]:
    raw = mapping.get(field)
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for {field!r}, got {type(raw).__name__}",
            stderr=stderr,
        )
    workers: list[int] = []
    for idx, entry in enumerate(raw):
        if not _is_non_bool_int(entry) or not isinstance(entry, int):
            raise SidecarProtocolError(
                f"{context}.{field}[{idx}]: expected integer, got {entry!r}",
                stderr=stderr,
            )
        if entry < 0 or entry > MAX_WORKER_ID:
            raise SidecarProtocolError(
                f"{context}.{field}[{idx}]: worker id out of range ({entry})",
                stderr=stderr,
            )
        workers.append(entry)
    return tuple(workers)


def _parse_deadlocks(
    mapping: Mapping[str, Any],
    context: str,
    *,
    stderr: str,
) -> tuple[tuple[int, ...], ...]:
    raw = mapping.get("deadlocks")
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for 'deadlocks', got {type(raw).__name__}",
            stderr=stderr,
        )
    cycles: list[tuple[int, ...]] = []
    for cycle_idx, cycle in enumerate(raw):
        if not isinstance(cycle, list) or len(cycle) == 0:
            raise SidecarProtocolError(
                f"{context}.deadlocks[{cycle_idx}]: expected non-empty array of worker IDs",
                stderr=stderr,
            )
        parsed_cycle: list[int] = []
        for entry_idx, entry in enumerate(cycle):
            if not _is_non_bool_int(entry) or not isinstance(entry, int):
                raise SidecarProtocolError(
                    f"{context}.deadlocks[{cycle_idx}][{entry_idx}]: expected integer, got {entry!r}",
                    stderr=stderr,
                )
            if entry < 0 or entry > MAX_WORKER_ID:
                raise SidecarProtocolError(
                    f"{context}.deadlocks[{cycle_idx}][{entry_idx}]: worker id out of range ({entry})",
                    stderr=stderr,
                )
            parsed_cycle.append(entry)
        cycles.append(tuple(parsed_cycle))
    return tuple(cycles)


def _parse_next_commands(raw: object, context: str, *, stderr: str) -> NextCommands:
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    _assert_no_unknown_keys(raw, _NEXT_COMMANDS_KEYS, context, stderr=stderr)
    return NextCommands(
        inspect=_require_str(raw, "inspect", context, stderr=stderr),
        replay=_require_str(raw, "replay", context, stderr=stderr),
        shrink=_require_str(raw, "shrink", context, stderr=stderr),
    )


def _parse_optional_shrunk_summary(
    mapping: Mapping[str, Any],
    context: str,
    *,
    stderr: str,
) -> ShrunkSummary | None:
    if "shrunk" not in mapping:
        return None
    raw = mapping["shrunk"]
    item_ctx = f"{context}.shrunk"
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{item_ctx}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    outcome = _require_str(raw, "outcome", item_ctx, stderr=stderr, non_empty=True)
    if outcome not in _VALID_SHRINK_OUTCOMES:
        raise SidecarProtocolError(
            f"{item_ctx}: unexpected outcome {outcome!r}",
            stderr=stderr,
        )
    if outcome == "not_reproduced":
        _assert_no_unknown_keys(raw, _SHRUNK_NOT_REPRODUCED_KEYS, item_ctx, stderr=stderr)
        return ShrunkSummary(
            outcome=outcome,
            initial_size=_require_int(raw, "initial_size", item_ctx, stderr=stderr, minimum=0),
            evaluations=_require_int(raw, "evaluations", item_ctx, stderr=stderr, minimum=0),
        )
    _assert_no_unknown_keys(raw, _SHRUNK_REPRODUCED_KEYS, item_ctx, stderr=stderr)
    return ShrunkSummary(
        outcome=outcome,
        initial_size=_require_int(raw, "initial_size", item_ctx, stderr=stderr, minimum=0),
        final_size=_require_int(raw, "final_size", item_ctx, stderr=stderr, minimum=0),
        evaluations=_require_int(raw, "evaluations", item_ctx, stderr=stderr, minimum=0),
        workers=_parse_workers(raw, "workers", item_ctx, stderr=stderr),
        faults=_parse_scheduled_faults(raw, "faults", item_ctx, stderr=stderr),
        preemptions=_parse_preemptions(raw, "preemptions", item_ctx, stderr=stderr),
        choices=_parse_choice_decisions(raw, "choices", item_ctx, stderr=stderr),
    )


def _parse_evolution_input(raw: object, context: str, *, stderr: str) -> EvolutionInput:
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    _assert_no_unknown_keys(raw, _EVOLUTION_INPUT_KEYS, context, stderr=stderr)
    seed = _require_int(raw, "seed", context, stderr=stderr, minimum=0)
    max_preemptions = _require_int(
        raw, "max_preemptions", context, stderr=stderr, minimum=0, maximum=_MAX_U32
    )
    yield_budget = _require_int(raw, "yield_budget", context, stderr=stderr, minimum=1)
    faults = _parse_scheduled_faults(raw, "faults", context, stderr=stderr)
    raw_choices = raw.get("choice_prefix")
    if not isinstance(raw_choices, list):
        raise SidecarProtocolError(
            f"{context}: expected array for 'choice_prefix', got {type(raw_choices).__name__}",
            stderr=stderr,
        )
    choice_prefix: list[int] = []
    for idx, entry in enumerate(raw_choices):
        if not _is_non_bool_int(entry) or not isinstance(entry, int) or entry < 0:
            raise SidecarProtocolError(
                f"{context}.choice_prefix[{idx}]: expected non-negative integer, got {entry!r}",
                stderr=stderr,
            )
        choice_prefix.append(entry)
    raw_overrides = raw.get("preemption_overrides")
    if not isinstance(raw_overrides, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object for 'preemption_overrides', "
            f"got {type(raw_overrides).__name__}",
            stderr=stderr,
        )
    overrides: dict[str, int] = {}
    for key, val in raw_overrides.items():
        if not isinstance(key, str) or _CANONICAL_UINT_KEY_RE.fullmatch(key) is None:
            raise SidecarProtocolError(
                f"{context}.preemption_overrides: invalid step key {key!r}",
                stderr=stderr,
            )
        if not _is_non_bool_int(val) or not isinstance(val, int) or val < 0 or val > MAX_WORKER_ID:
            raise SidecarProtocolError(
                f"{context}.preemption_overrides[{key!r}]: expected worker ID int, got {val!r}",
                stderr=stderr,
            )
        overrides[key] = val
    return EvolutionInput(
        seed=seed,
        max_preemptions=max_preemptions,
        yield_budget=yield_budget,
        faults=faults,
        choice_prefix=tuple(choice_prefix),
        preemption_overrides=MappingProxyType(overrides),
    )


def _extract_envelope_data(
    payload: Mapping[str, Any],
    *,
    expected_command: str,
    valid_outcomes: frozenset[str],
    returncode: int,
    stderr: str,
) -> tuple[str, int, Mapping[str, Any]]:
    raw_version = payload.get("schema_version")
    if _is_non_bool_int(raw_version) and isinstance(raw_version, int):
        if raw_version != CLI_SCHEMA_VERSION:
            raise ProtocolMismatchError(
                f"pgsim {expected_command}: unsupported schema_version "
                f"(got {raw_version}, expected {CLI_SCHEMA_VERSION})",
                server_version=raw_version,
                expected_version=CLI_SCHEMA_VERSION,
            )
    else:
        raise SidecarProtocolError(
            f"pgsim {expected_command}: missing or invalid schema_version "
            f"(got {raw_version!r}, expected {CLI_SCHEMA_VERSION})",
            stderr=stderr,
        )

    command = payload.get("command")
    if command != expected_command:
        raise SidecarProtocolError(
            f"pgsim {expected_command}: unexpected command field {command!r}",
            stderr=stderr,
        )

    outcome = payload.get("outcome")
    if not isinstance(outcome, str) or not outcome:
        raise SidecarProtocolError(
            f"pgsim {expected_command}: missing outcome field in JSON output",
            stderr=stderr,
        )

    if outcome == "error":
        err = payload.get("error")
        if isinstance(err, Mapping):
            code = err.get("code") if isinstance(err.get("code"), str) else None
            message = err.get("message") if isinstance(err.get("message"), str) else None
            if code and message:
                raise SidecarError(
                    f"pgsim {expected_command} error ({code}): {message}",
                    stderr=stderr,
                )
            if code:
                raise SidecarError(
                    f"pgsim {expected_command} error ({code})",
                    stderr=stderr,
                )
            if message:
                raise SidecarError(
                    f"pgsim {expected_command} error: {message}",
                    stderr=stderr,
                )
        raise SidecarError(
            f"pgsim {expected_command} returned error envelope (exit={returncode})",
            stderr=stderr,
        )

    if outcome not in valid_outcomes:
        raise SidecarProtocolError(
            f"pgsim {expected_command}: unexpected outcome {outcome!r}",
            stderr=stderr,
        )

    duration_ms = _require_int(
        payload,
        "duration_ms",
        f"pgsim {expected_command}",
        stderr=stderr,
        minimum=0,
    )
    data = payload.get("data")
    if not isinstance(data, Mapping):
        raise SidecarProtocolError(
            f"pgsim {expected_command}: missing or invalid 'data' object in JSON envelope",
            stderr=stderr,
        )
    return outcome, duration_ms, data


def _parse_harness_diagnostics(
    payload: Mapping[str, Any],
    context: str,
    *,
    stderr: str,
) -> tuple[str | None, str | None, int | None]:
    return (
        _optional_str_field(payload, "harness_stdout_tail", context, stderr=stderr),
        _optional_str_field(payload, "harness_stderr_tail", context, stderr=stderr),
        _optional_int_field(
            payload,
            "harness_exit_code",
            context,
            stderr=stderr,
            minimum=_MIN_I32,
            maximum=_MAX_I32,
        ),
    )


def _parse_optional_next_commands(
    payload: Mapping[str, Any],
    context: str,
    *,
    stderr: str,
) -> NextCommands | None:
    if "next_commands" not in payload:
        return None
    return _parse_next_commands(
        payload["next_commands"], f"{context}.next_commands", stderr=stderr
    )


_HARNESS_DIAGNOSTIC_KEYS: Final[tuple[str, ...]] = (
    "harness_stdout_tail",
    "harness_stderr_tail",
    "harness_exit_code",
)


def _parse_verify_entry(raw: object, context: str, *, stderr: str) -> VerifyEntryResult:
    if not isinstance(raw, Mapping):
        raise SidecarProtocolError(
            f"{context}: expected object, got {type(raw).__name__}",
            stderr=stderr,
        )
    _assert_no_unknown_keys(raw, _VERIFY_ENTRY_KEYS, context, stderr=stderr)
    status: VerifyTraceStatus = _require_parsed(
        raw, "status", VerifyTraceStatus.parse, context, stderr=stderr
    )
    if status == VerifyTraceStatus.PASSED:
        for forbidden_key in ("reason", *_HARNESS_DIAGNOSTIC_KEYS):
            if forbidden_key in raw:
                raise SidecarProtocolError(
                    f"{context}: unexpected {forbidden_key!r} field when status is 'passed'",
                    stderr=stderr,
                )
        reason: str | None = None
        stdout_tail: str | None = None
        harness_stderr_tail: str | None = None
        exit_code: int | None = None
    else:
        reason = _require_str(raw, "reason", context, stderr=stderr, non_empty=True)
        stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
            raw, context, stderr=stderr
        )
    return VerifyEntryResult(
        name=_require_str(raw, "name", context, stderr=stderr, non_empty=True, non_blank=True),
        path=_require_str(raw, "path", context, stderr=stderr, non_empty=True, non_blank=True),
        status=status,
        duration_ms=_require_int(raw, "duration_ms", context, stderr=stderr, minimum=0),
        reason=reason,
        observed_site_count=_require_int(
            raw, "observed_site_count", context, stderr=stderr, minimum=0
        ),
        faults_fired=_parse_scheduled_faults(raw, "faults_fired", context, stderr=stderr),
        deadlocks=_parse_deadlocks(raw, context, stderr=stderr),
        choices=_parse_choice_decisions(raw, "choices", context, stderr=stderr),
        coverage_features=_require_int(
            raw, "coverage_features", context, stderr=stderr, minimum=0
        ),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
    )


def _parse_verify_results(
    mapping: Mapping[str, Any],
    context: str,
    *,
    stderr: str,
) -> tuple[VerifyEntryResult, ...]:
    raw = mapping.get("results")
    if not isinstance(raw, list):
        raise SidecarProtocolError(
            f"{context}: expected array for 'results', got {type(raw).__name__}",
            stderr=stderr,
        )
    return tuple(
        _parse_verify_entry(item, f"{context}.results[{idx}]", stderr=stderr)
        for idx, item in enumerate(raw)
    )


def _parse_verify_result(
    payload: Mapping[str, Any],
    *,
    returncode: int,
    stderr: str,
) -> VerifyResult:
    context = "pgsim verify"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="verify",
        valid_outcomes=_VALID_VERIFY_OUTCOMES,
        returncode=returncode,
        stderr=stderr,
    )
    traces_replayed = _require_int(
        data, "traces_replayed", context, stderr=stderr, minimum=0
    )
    passed_count = _require_int(data, "passed_count", context, stderr=stderr, minimum=0)
    failed_count = _require_int(data, "failed_count", context, stderr=stderr, minimum=0)
    results = _parse_verify_results(data, context, stderr=stderr)

    try:
        _validate_verify_invariants(
            outcome=outcome,
            traces_replayed=traces_replayed,
            passed_count=passed_count,
            failed_count=failed_count,
            results=results,
            returncode=returncode,
            context=context,
        )
    except ValueError as exc:
        raise SidecarProtocolError(str(exc), stderr=stderr) from exc

    return VerifyResult(
        ok=(returncode == 0 and outcome == "passed"),
        outcome=outcome,
        duration_ms=duration_ms,
        traces_replayed=traces_replayed,
        passed_count=passed_count,
        failed_count=failed_count,
        results=results,
        returncode=returncode,
        stderr=stderr,
        raw=payload,
    )
