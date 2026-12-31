"""Frozen, validated DTOs and result types for ``pgsim`` CLI runners."""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any, Final

from .types import (
    ChoiceDomain,
    ExploreDivergence,
    FaultKind,
    IsolationLevel,
    MAX_WORKER_ID,
    SiteKind,
    SqlFingerprint,
    VerifyTraceStatus,
    WorkerId,
    _validate_non_bool_int_range,
)

_VALID_EXPLORE_OUTCOMES: Final[frozenset[str]] = frozenset({"all_passed", "failure_found"})
_VALID_SWEEP_OUTCOMES: Final[frozenset[str]] = frozenset(
    {"all_passed", "baseline_failed", "failure_found"}
)
_VALID_FUZZ_OUTCOMES: Final[frozenset[str]] = frozenset({"all_passed", "failure_found"})
_VALID_SHRINK_OUTCOMES: Final[frozenset[str]] = frozenset({"reproduced", "not_reproduced"})
_VALID_REPLAY_OUTCOMES: Final[frozenset[str]] = frozenset({"passed", "failed"})
_VALID_VERIFY_OUTCOMES: Final[frozenset[str]] = frozenset({"passed", "failed"})
_CANONICAL_UINT_KEY_RE: Final[re.Pattern[str]] = re.compile(r"0|[1-9][0-9]*")
_MAX_U32: Final[int] = 0xFFFF_FFFF
_MIN_I32: Final[int] = -(2**31)
_MAX_I32: Final[int] = 2**31 - 1

__all__ = [
    "ChoiceDecision",
    "EvolutionInput",
    "ExploreDivergence",
    "ExploreResult",
    "FuzzResult",
    "NextCommands",
    "PreemptionPoint",
    "ReplayResult",
    "ScheduledFault",
    "ShrinkResult",
    "ShrunkSummary",
    "SweepResult",
    "TriggeredFault",
    "VerifyEntryResult",
    "VerifyResult",
    "VerifyTraceStatus",
]


def _freeze_raw_mapping(raw: Mapping[str, Any]) -> Mapping[str, Any]:
    if isinstance(raw, MappingProxyType):
        return raw
    if not isinstance(raw, Mapping):
        raise ValueError(f"raw must be a mapping, got {type(raw).__name__}")
    return MappingProxyType(dict(raw))


def _validate_ok_flag(
    *,
    ok: bool,
    returncode: int,
    expected: bool,
    context: str,
) -> None:
    if not isinstance(ok, bool):
        raise ValueError(f"{context}.ok must be a bool, got {ok!r}")
    if isinstance(returncode, bool) or not isinstance(returncode, int):
        raise ValueError(f"{context}.returncode must be an int, got {returncode!r}")
    if ok != expected:
        raise ValueError(f"{context}.ok={ok} contradicts expected={expected}")


@dataclass(frozen=True, slots=True)
class ScheduledFault:
    """Scheduled fault targeted at a logical worker and wire site index."""

    worker: int
    site_index: int
    kind: FaultKind

    def __post_init__(self) -> None:
        wid = WorkerId.coerce(self.worker)
        object.__setattr__(self, "worker", wid.value)
        _validate_non_bool_int_range(self.site_index, "site_index", minimum=0)
        object.__setattr__(self, "kind", FaultKind.coerce(self.kind))


@dataclass(frozen=True, slots=True)
class TriggeredFault:
    """Enriched metadata for the fault site that triggered a failing sweep run.

    ``sql_fingerprint``, when present, is validated via :class:`SqlFingerprint` and stored as a
    canonical 16-character lowercase hexadecimal ``str``.
    """

    worker: int
    site_index: int
    kind: FaultKind
    site_kind: SiteKind | None = None
    sql_fingerprint: str | None = None
    isolation: IsolationLevel | None = None

    def __post_init__(self) -> None:
        wid = WorkerId.coerce(self.worker)
        object.__setattr__(self, "worker", wid.value)
        _validate_non_bool_int_range(self.site_index, "site_index", minimum=0)
        object.__setattr__(self, "kind", FaultKind.coerce(self.kind))
        if self.site_kind is not None:
            object.__setattr__(self, "site_kind", SiteKind.coerce(self.site_kind))
        if self.sql_fingerprint is not None:
            fp = SqlFingerprint.coerce(self.sql_fingerprint)
            object.__setattr__(self, "sql_fingerprint", fp.value)
        if self.isolation is not None:
            object.__setattr__(self, "isolation", IsolationLevel.coerce(self.isolation))


@dataclass(frozen=True, slots=True)
class ChoiceDecision:
    """Deterministic ``any()`` choice decision recorded in CLI output."""

    index: int
    worker: int
    domain_len: int
    value: int

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(self.index, "index", minimum=0)
        wid = WorkerId.coerce(self.worker)
        object.__setattr__(self, "worker", wid.value)
        dom = ChoiceDomain.coerce(self.domain_len)
        object.__setattr__(self, "domain_len", dom.length)
        _validate_non_bool_int_range(self.value, "value", minimum=0)
        if self.value >= dom.length:
            raise ValueError(f"value must be < domain_len ({dom.length}), got {self.value}")


@dataclass(frozen=True, slots=True)
class PreemptionPoint:
    """Preemption override retained in a shrunk failing scenario."""

    step: int
    next_worker: int

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(self.step, "step", minimum=0)
        wid = WorkerId.coerce(self.next_worker)
        object.__setattr__(self, "next_worker", wid.value)


@dataclass(frozen=True, slots=True)
class NextCommands:
    """Suggested redacted follow-up CLI commands for a saved ``.trace`` v1 file."""

    inspect: str
    replay: str
    shrink: str

    def __post_init__(self) -> None:
        for field_name, val in (
            ("inspect", self.inspect),
            ("replay", self.replay),
            ("shrink", self.shrink),
        ):
            if not isinstance(val, str):
                raise ValueError(f"{field_name} must be a str, got {type(val).__name__}")


@dataclass(frozen=True, slots=True)
class EvolutionInput:
    """Genome emitted by ``pgsim fuzz`` when a failure is found."""

    seed: int
    max_preemptions: int
    yield_budget: int
    faults: tuple[ScheduledFault, ...]
    choice_prefix: tuple[int, ...]
    preemption_overrides: Mapping[str, int]

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(self.seed, "seed", minimum=0)
        _validate_non_bool_int_range(
            self.max_preemptions, "max_preemptions", minimum=0, maximum=_MAX_U32
        )
        _validate_non_bool_int_range(self.yield_budget, "yield_budget", minimum=1)
        if not isinstance(self.faults, tuple) or not all(
            isinstance(item, ScheduledFault) for item in self.faults
        ):
            raise ValueError("faults must be a tuple of ScheduledFault")
        if not isinstance(self.choice_prefix, tuple):
            raise ValueError("choice_prefix must be a tuple of non-negative ints")
        for idx, val in enumerate(self.choice_prefix):
            _validate_non_bool_int_range(val, f"choice_prefix[{idx}]", minimum=0)
        if not isinstance(self.preemption_overrides, Mapping):
            raise ValueError("preemption_overrides must be a mapping of str to int")
        frozen: dict[str, int] = {}
        for key, worker in self.preemption_overrides.items():
            if not isinstance(key, str) or _CANONICAL_UINT_KEY_RE.fullmatch(key) is None:
                raise ValueError(
                    "preemption_overrides key must be canonical non-negative integer string, "
                    f"got {key!r}"
                )
            frozen[key] = WorkerId.coerce(worker).value
        object.__setattr__(self, "preemption_overrides", MappingProxyType(frozen))


@dataclass(frozen=True, slots=True)
class ShrunkSummary:
    """Minimized failure summary attached when ``--auto-shrink`` runs on a failure."""

    outcome: str
    initial_size: int
    evaluations: int
    final_size: int | None = None
    workers: tuple[int, ...] = ()
    faults: tuple[ScheduledFault, ...] = ()
    preemptions: tuple[PreemptionPoint, ...] = ()
    choices: tuple[ChoiceDecision, ...] = ()

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_SHRINK_OUTCOMES:
            raise ValueError(f"invalid ShrunkSummary.outcome {self.outcome!r}")
        _validate_non_bool_int_range(self.initial_size, "initial_size", minimum=0)
        _validate_non_bool_int_range(self.evaluations, "evaluations", minimum=0)
        if self.outcome == "reproduced":
            if self.final_size is None:
                raise ValueError("ShrunkSummary.final_size is required when outcome='reproduced'")
            _validate_non_bool_int_range(self.final_size, "final_size", minimum=0)
        elif self.final_size is not None:
            raise ValueError("ShrunkSummary.final_size must be None when outcome='not_reproduced'")

    @property
    def reproduced(self) -> bool:
        """Return ``True`` when auto-shrinking reproduced the failure."""
        return self.outcome == "reproduced"


@dataclass(frozen=True, slots=True)
class ExploreResult:
    """Typed result parsed from ``pgsim explore``."""

    ok: bool
    outcome: str
    duration_ms: int
    runs_executed: int
    pruned_branches: int | None
    diverged_branches: int | None
    run_index: int | None
    reason: str | None
    choices: tuple[ChoiceDecision, ...]
    trace_out: str | None
    observed_site_count: int
    deadlocks: tuple[tuple[int, ...], ...]
    coverage_features: int
    harness_stdout_tail: str | None
    harness_stderr_tail: str | None
    harness_exit_code: int | None
    next_commands: NextCommands | None
    returncode: int
    stderr: str
    raw: Mapping[str, Any]
    shrunk: ShrunkSummary | None = None

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_EXPLORE_OUTCOMES:
            raise ValueError(f"invalid ExploreResult.outcome {self.outcome!r}")
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "all_passed"),
            context="ExploreResult",
        )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))


@dataclass(frozen=True, slots=True)
class SweepResult:
    """Typed result parsed from ``pgsim sweep``."""

    ok: bool
    outcome: str
    duration_ms: int
    faults_tested: int
    reason: str | None
    fault: ScheduledFault | None
    triggered_fault: TriggeredFault | None
    trace_out: str | None
    observed_site_count: int
    faults_fired: tuple[ScheduledFault, ...]
    deadlocks: tuple[tuple[int, ...], ...]
    coverage_features: int
    harness_stdout_tail: str | None
    harness_stderr_tail: str | None
    harness_exit_code: int | None
    next_commands: NextCommands | None
    returncode: int
    stderr: str
    raw: Mapping[str, Any]
    shrunk: ShrunkSummary | None = None

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_SWEEP_OUTCOMES:
            raise ValueError(f"invalid SweepResult.outcome {self.outcome!r}")
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "all_passed"),
            context="SweepResult",
        )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))


@dataclass(frozen=True, slots=True)
class FuzzResult:
    """Typed result parsed from ``pgsim fuzz``."""

    ok: bool
    outcome: str
    duration_ms: int
    runs_executed: int
    runs_attempted: int
    corpus_size: int | None
    coverage_features: int
    run_index: int | None
    reason: str | None
    input: EvolutionInput | None
    trace_out: str | None
    observed_site_count: int
    faults_fired: tuple[ScheduledFault, ...]
    deadlocks: tuple[tuple[int, ...], ...]
    choices: tuple[ChoiceDecision, ...]
    harness_stdout_tail: str | None
    harness_stderr_tail: str | None
    harness_exit_code: int | None
    next_commands: NextCommands | None
    returncode: int
    stderr: str
    raw: Mapping[str, Any]
    shrunk: ShrunkSummary | None = None

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_FUZZ_OUTCOMES:
            raise ValueError(f"invalid FuzzResult.outcome {self.outcome!r}")
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "all_passed"),
            context="FuzzResult",
        )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))


@dataclass(frozen=True, slots=True)
class ShrinkResult:
    """Typed result parsed from ``pgsim shrink``."""

    ok: bool
    outcome: str
    duration_ms: int
    initial_size: int
    final_size: int | None
    evaluations: int
    workers: tuple[int, ...]
    faults: tuple[ScheduledFault, ...]
    preemptions: tuple[PreemptionPoint, ...]
    choices: tuple[ChoiceDecision, ...]
    trace_out: str | None
    next_commands: NextCommands | None
    returncode: int
    stderr: str
    raw: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_SHRINK_OUTCOMES:
            raise ValueError(f"invalid ShrinkResult.outcome {self.outcome!r}")
        _validate_non_bool_int_range(self.initial_size, "initial_size", minimum=0)
        _validate_non_bool_int_range(self.evaluations, "evaluations", minimum=0)
        if self.outcome == "reproduced":
            if self.final_size is None:
                raise ValueError("ShrinkResult.final_size is required when outcome='reproduced'")
            _validate_non_bool_int_range(self.final_size, "final_size", minimum=0)
        elif self.final_size is not None:
            raise ValueError("ShrinkResult.final_size must be None when outcome='not_reproduced'")
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "reproduced"),
            context="ShrinkResult",
        )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))

    @property
    def reproduced(self) -> bool:
        """Return ``True`` when the trace reproduced (derived from ``outcome``)."""
        return self.outcome == "reproduced"


@dataclass(frozen=True, slots=True)
class ReplayResult:
    """Typed result parsed from one-shot ``pgsim replay <trace> -- <cmd>``."""

    ok: bool
    outcome: str
    reason: str | None
    observed_site_count: int
    faults_fired: tuple[ScheduledFault, ...]
    deadlocks: tuple[tuple[int, ...], ...]
    choices: tuple[ChoiceDecision, ...]
    coverage_features: int
    trace_out: str | None
    next_commands: NextCommands | None
    harness_stdout_tail: str | None
    harness_stderr_tail: str | None
    harness_exit_code: int | None
    duration_ms: int
    returncode: int
    stderr: str
    raw: Mapping[str, Any]

    def __post_init__(self) -> None:
        if self.outcome not in _VALID_REPLAY_OUTCOMES:
            raise ValueError(f"invalid ReplayResult.outcome {self.outcome!r}")
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "passed"),
            context="ReplayResult",
        )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))


def _validate_deadlock_cycles(deadlocks: object, context: str) -> None:
    if not isinstance(deadlocks, tuple):
        raise ValueError(f"{context}.deadlocks must be a tuple of tuples of worker IDs")
    for cycle_idx, cycle in enumerate(deadlocks):
        if not isinstance(cycle, tuple) or len(cycle) == 0:
            raise ValueError(
                f"{context}.deadlocks[{cycle_idx}] must be a non-empty tuple of worker IDs"
            )
        for entry_idx, worker_id in enumerate(cycle):
            _validate_non_bool_int_range(
                worker_id,
                f"{context}.deadlocks[{cycle_idx}][{entry_idx}]",
                minimum=0,
                maximum=MAX_WORKER_ID,
            )


def _validate_harness_diagnostics_fields(
    stdout_tail: object,
    stderr_tail: object,
    exit_code: object,
    context: str,
) -> None:
    if stdout_tail is not None and not isinstance(stdout_tail, str):
        raise ValueError(
            f"{context}.harness_stdout_tail must be str or None, got {type(stdout_tail).__name__}"
        )
    if stderr_tail is not None and not isinstance(stderr_tail, str):
        raise ValueError(
            f"{context}.harness_stderr_tail must be str or None, got {type(stderr_tail).__name__}"
        )
    if exit_code is not None:
        _validate_non_bool_int_range(
            exit_code,
            f"{context}.harness_exit_code",
            minimum=_MIN_I32,
            maximum=_MAX_I32,
        )


def _validate_verify_invariants(
    *,
    outcome: str,
    traces_replayed: int,
    passed_count: int,
    failed_count: int,
    results: tuple[VerifyEntryResult, ...],
    returncode: int,
    context: str,
) -> None:
    if outcome not in _VALID_VERIFY_OUTCOMES:
        raise ValueError(f"invalid {context}.outcome {outcome!r}")
    _validate_non_bool_int_range(traces_replayed, f"{context}.traces_replayed", minimum=0)
    _validate_non_bool_int_range(passed_count, f"{context}.passed_count", minimum=0)
    _validate_non_bool_int_range(failed_count, f"{context}.failed_count", minimum=0)
    if isinstance(returncode, bool) or not isinstance(returncode, int):
        raise ValueError(f"{context}.returncode must be an int, got {returncode!r}")
    if not isinstance(results, tuple) or not all(
        isinstance(entry, VerifyEntryResult) for entry in results
    ):
        raise ValueError(f"{context}.results must be a tuple of VerifyEntryResult")

    if traces_replayed != len(results):
        raise ValueError(
            f"{context}: traces_replayed ({traces_replayed}) does not match "
            f"len(results) ({len(results)})"
        )
    if passed_count + failed_count != traces_replayed:
        raise ValueError(
            f"{context}: passed_count ({passed_count}) + failed_count ({failed_count}) "
            f"does not equal traces_replayed ({traces_replayed})"
        )

    actual_passed = sum(1 for entry in results if entry.status == VerifyTraceStatus.PASSED)
    actual_failed = len(results) - actual_passed
    if passed_count != actual_passed or failed_count != actual_failed:
        raise ValueError(
            f"{context}: counts (passed={passed_count}, failed={failed_count}) do not match "
            f"results (passed={actual_passed}, failed={actual_failed})"
        )

    if outcome == "passed" and failed_count != 0:
        raise ValueError(
            f"{context}: outcome 'passed' contradicts failed_count={failed_count}"
        )
    if outcome == "failed" and failed_count == 0:
        raise ValueError(f"{context}: outcome 'failed' requires failed_count > 0")

    has_runtime_or_divergence = any(
        entry.status in (VerifyTraceStatus.DIVERGED, VerifyTraceStatus.ERROR)
        for entry in results
    )
    if returncode == 0:
        if outcome != "passed" or failed_count != 0 or has_runtime_or_divergence:
            raise ValueError(
                f"{context}: exit code 0 contradicts outcome {outcome!r} "
                f"(failed_count={failed_count})"
            )
    elif returncode == 1:
        if outcome != "failed" or failed_count == 0 or has_runtime_or_divergence:
            raise ValueError(
                f"{context}: exit code 1 contradicts outcome {outcome!r} "
                f"(failed_count={failed_count}, "
                f"runtime_or_divergence={has_runtime_or_divergence})"
            )
    elif returncode == 3:
        if outcome != "failed" or failed_count == 0 or not has_runtime_or_divergence:
            raise ValueError(
                f"{context}: exit code 3 contradicts outcome {outcome!r} "
                f"(failed_count={failed_count}, "
                f"runtime_or_divergence={has_runtime_or_divergence})"
            )
    else:
        raise ValueError(
            f"{context}: unexpected exit code {returncode} for outcome {outcome!r}"
        )


@dataclass(frozen=True, slots=True)
class VerifyEntryResult:
    """Typed per-trace result parsed from ``pgsim verify``."""

    name: str
    path: str
    status: VerifyTraceStatus
    duration_ms: int
    reason: str | None
    observed_site_count: int
    faults_fired: tuple[ScheduledFault, ...]
    deadlocks: tuple[tuple[int, ...], ...]
    choices: tuple[ChoiceDecision, ...]
    coverage_features: int
    harness_stdout_tail: str | None = None
    harness_stderr_tail: str | None = None
    harness_exit_code: int | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.name, str) or not self.name.strip():
            raise ValueError(
                f"VerifyEntryResult.name must be a non-empty, non-blank str, got {self.name!r}"
            )
        if not isinstance(self.path, str) or not self.path.strip():
            raise ValueError(
                f"VerifyEntryResult.path must be a non-empty, non-blank str, got {self.path!r}"
            )
        status = VerifyTraceStatus.coerce(self.status)
        object.__setattr__(self, "status", status)
        _validate_non_bool_int_range(self.duration_ms, "duration_ms", minimum=0)
        _validate_non_bool_int_range(
            self.observed_site_count, "observed_site_count", minimum=0
        )
        _validate_non_bool_int_range(
            self.coverage_features, "coverage_features", minimum=0
        )
        if not isinstance(self.faults_fired, tuple) or not all(
            isinstance(item, ScheduledFault) for item in self.faults_fired
        ):
            raise ValueError(
                "VerifyEntryResult.faults_fired must be a tuple of ScheduledFault"
            )
        _validate_deadlock_cycles(self.deadlocks, "VerifyEntryResult")
        if not isinstance(self.choices, tuple) or not all(
            isinstance(item, ChoiceDecision) for item in self.choices
        ):
            raise ValueError(
                "VerifyEntryResult.choices must be a tuple of ChoiceDecision"
            )
        _validate_harness_diagnostics_fields(
            self.harness_stdout_tail,
            self.harness_stderr_tail,
            self.harness_exit_code,
            "VerifyEntryResult",
        )
        if status == VerifyTraceStatus.PASSED:
            if self.reason is not None:
                raise ValueError(
                    "VerifyEntryResult.reason must be None when status is 'passed'"
                )
            if (
                self.harness_stdout_tail is not None
                or self.harness_stderr_tail is not None
                or self.harness_exit_code is not None
            ):
                raise ValueError(
                    "VerifyEntryResult harness diagnostics must be None when status is 'passed'"
                )
        elif not isinstance(self.reason, str) or not self.reason:
            raise ValueError(
                f"VerifyEntryResult.reason must be a non-empty str when status is {status.value!r}"
            )

    @property
    def ok(self) -> bool:
        """Return ``True`` when this trace entry passed."""
        return self.status == VerifyTraceStatus.PASSED


@dataclass(frozen=True, slots=True)
class VerifyResult:
    """Typed result parsed from ``pgsim verify <trace_dir> -- <cmd>``."""

    ok: bool
    outcome: str
    duration_ms: int
    traces_replayed: int
    passed_count: int
    failed_count: int
    results: tuple[VerifyEntryResult, ...]
    returncode: int
    stderr: str
    raw: Mapping[str, Any]

    def __post_init__(self) -> None:
        _validate_non_bool_int_range(self.duration_ms, "duration_ms", minimum=0)
        _validate_verify_invariants(
            outcome=self.outcome,
            traces_replayed=self.traces_replayed,
            passed_count=self.passed_count,
            failed_count=self.failed_count,
            results=self.results,
            returncode=self.returncode,
            context="VerifyResult",
        )
        _validate_ok_flag(
            ok=self.ok,
            returncode=self.returncode,
            expected=(self.returncode == 0 and self.outcome == "passed"),
            context="VerifyResult",
        )
        if not isinstance(self.stderr, str):
            raise ValueError(
                f"VerifyResult.stderr must be a str, got {type(self.stderr).__name__}"
            )
        object.__setattr__(self, "raw", _freeze_raw_mapping(self.raw))
