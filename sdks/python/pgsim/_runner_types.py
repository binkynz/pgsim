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
    SiteKind,
    SqlFingerprint,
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
_CANONICAL_UINT_KEY_RE: Final[re.Pattern[str]] = re.compile(r"0|[1-9][0-9]*")
_MAX_U32: Final[int] = 0xFFFF_FFFF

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
