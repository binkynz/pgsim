"""Zero-dependency typed runners for ``pgsim explore``, ``sweep``, ``fuzz``, and ``shrink``."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

from ._runner_decode import (
    _optional_int_field,
    _optional_str_field,
    _parse_choice_decisions,
    _parse_deadlocks,
    _parse_evolution_input,
    _parse_harness_diagnostics,
    _parse_optional_next_commands,
    _parse_preemptions,
    _parse_scheduled_fault,
    _parse_scheduled_faults,
    _parse_triggered_fault,
    _parse_workers,
    _require_bool,
    _require_int,
    _validate_envelope_header,
    _validate_status,
)
from ._runner_exec import (
    _append_common_tail,
    _format_worker_arg,
    _parse_enum_sequence,
    _parse_fingerprints,
    _parse_optional_fault_policy,
    _run_cli_json,
    _start_cli_command,
    _validate_extra_args,
    _validate_int_bound,
    _validate_optional_trace_out,
    _validate_timeout_arg,
    _validate_trace_path,
)
from ._runner_types import (
    ChoiceDecision,
    EvolutionInput,
    ExploreDivergence,
    ExploreResult,
    FuzzResult,
    NextCommands,
    PreemptionPoint,
    ScheduledFault,
    ShrinkResult,
    SweepResult,
    SweepSampling,
    TriggeredFault,
    _VALID_EXPLORE_STATUSES,
    _VALID_FUZZ_STATUSES,
    _VALID_SHRINK_OUTCOMES,
    _VALID_SWEEP_STATUSES,
)
from .errors import SidecarProtocolError
from .types import (
    ExploreDivergenceInput,
    FaultKind,
    FaultPolicyInput,
    MAX_WORKER_ID,
    NonEmptyCommand,
    PostgresEndpoint,
    SamplingStrategy,
    SamplingStrategyInput,
    SiteKind,
    SqlFingerprint,
    WorkerId,
    _MAX_U64,
)

__all__ = [
    "ChoiceDecision",
    "EvolutionInput",
    "ExploreDivergence",
    "ExploreResult",
    "FuzzResult",
    "NextCommands",
    "PreemptionPoint",
    "ScheduledFault",
    "ShrinkResult",
    "SweepResult",
    "SweepSampling",
    "TriggeredFault",
    "explore",
    "fuzz",
    "shrink",
    "sweep",
]


def explore(
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    reset_sql: str | None = None,
    max_choice_runs: int | None = None,
    max_choice_depth: int | None = None,
    max_dpor_runs: int | None = None,
    max_preemptions: int | None = None,
    max_steps: int | None = None,
    divergence: ExploreDivergenceInput | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> ExploreResult:
    """Run ``pgsim explore --json`` and return a typed :class:`ExploreResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON output) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_int_bound("max_choice_runs", max_choice_runs, minimum=1)
    _validate_int_bound("max_choice_depth", max_choice_depth, minimum=0)
    _validate_int_bound("max_dpor_runs", max_dpor_runs, minimum=1)
    _validate_int_bound(
        "max_preemptions", max_preemptions, minimum=0, maximum=MAX_WORKER_ID
    )
    _validate_int_bound("max_steps", max_steps, minimum=1)
    parsed_divergence = (
        ExploreDivergence.coerce(divergence).value if divergence is not None else None
    )
    validated_trace_out = _validate_optional_trace_out(trace_out)

    cmd = _start_cli_command("explore", upstream=upstream, binary=binary)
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
    if parsed_divergence is not None:
        cmd.extend(["--divergence", parsed_divergence])
    if validated_trace_out is not None:
        cmd.extend(["--trace-out", validated_trace_out])
    cmd.extend(validated_extra)
    cmd.extend(["--json", "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim explore"
    outcome, duration_ms = _validate_envelope_header(
        payload, expected_command="explore", returncode=returncode, stderr=stderr_text
    )
    status = _validate_status(
        payload,
        expected_command="explore",
        outcome=outcome,
        valid_statuses=_VALID_EXPLORE_STATUSES,
        stderr=stderr_text,
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        payload, context, stderr=stderr_text
    )
    next_commands = _parse_optional_next_commands(payload, context, stderr=stderr_text)

    return ExploreResult(
        ok=(returncode == 0 and outcome == "all_passed" and status == "all_passed"),
        outcome=outcome,
        status=status,
        duration_ms=duration_ms,
        runs_executed=_require_int(
            payload, "runs_executed", context, stderr=stderr_text, minimum=0
        ),
        pruned_branches=_optional_int_field(
            payload, "pruned_branches", context, stderr=stderr_text, minimum=0
        ),
        diverged_branches=_optional_int_field(
            payload, "diverged_branches", context, stderr=stderr_text, minimum=0
        ),
        run_index=_optional_int_field(
            payload, "run_index", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(payload, "reason", context, stderr=stderr_text),
        choices=_parse_choice_decisions(payload, "choices", context, stderr=stderr_text),
        trace_out=_optional_str_field(payload, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            payload, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        deadlocks=_parse_deadlocks(payload, context, stderr=stderr_text),
        coverage_features=_require_int(
            payload, "coverage_features", context, stderr=stderr_text, minimum=0
        ),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
    )


def sweep(
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    seed: int | None = None,
    max_preemptions: int | None = None,
    yield_budget: int | None = None,
    fault_kinds: Sequence[FaultKind | str] = (),
    site_kinds: Sequence[SiteKind | str] = (),
    workers: Sequence[WorkerId | int | str] = (),
    fingerprints: Sequence[SqlFingerprint | str] = (),
    fault_policy: FaultPolicyInput | None = None,
    sampling: SamplingStrategyInput | None = None,
    include_tx_control: bool = False,
    max_faults: int | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> SweepResult:
    """Run ``pgsim sweep --json`` and return a typed :class:`SweepResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON output) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_int_bound("seed", seed, minimum=0, maximum=_MAX_U64)
    _validate_int_bound(
        "max_preemptions", max_preemptions, minimum=0, maximum=MAX_WORKER_ID
    )
    _validate_int_bound("yield_budget", yield_budget, minimum=1)
    parsed_fault_kinds = _parse_enum_sequence("fault_kinds", fault_kinds, FaultKind)
    parsed_site_kinds = _parse_enum_sequence("site_kinds", site_kinds, SiteKind)
    fingerprint_tokens = _parse_fingerprints(fingerprints)
    _validate_int_bound("max_faults", max_faults, minimum=0)
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    parsed_sampling = (
        SamplingStrategy.coerce(sampling).value if sampling is not None else None
    )
    worker_tokens = [_format_worker_arg(worker) for worker in workers]
    validated_trace_out = _validate_optional_trace_out(trace_out)

    cmd = _start_cli_command("sweep", upstream=upstream, binary=binary)
    if seed is not None:
        cmd.extend(["--seed", str(seed)])
    if max_preemptions is not None:
        cmd.extend(["--max-preemptions", str(max_preemptions)])
    if yield_budget is not None:
        cmd.extend(["--yield-budget", str(yield_budget)])
    for kind in parsed_fault_kinds:
        cmd.extend(["--fault-kind", kind])
    for site_kind in parsed_site_kinds:
        cmd.extend(["--site-kind", site_kind])
    for token in worker_tokens:
        cmd.extend(["--worker", token])
    for fingerprint in fingerprint_tokens:
        cmd.extend(["--fingerprint", fingerprint])
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    if parsed_sampling is not None:
        cmd.extend(["--sampling", parsed_sampling])
    if include_tx_control:
        cmd.append("--include-tx-control")
    if max_faults is not None:
        cmd.extend(["--max-faults", str(max_faults)])
    _append_common_tail(
        cmd,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend(["--json", "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim sweep"
    outcome, duration_ms = _validate_envelope_header(
        payload, expected_command="sweep", returncode=returncode, stderr=stderr_text
    )
    status = _validate_status(
        payload,
        expected_command="sweep",
        outcome=outcome,
        valid_statuses=_VALID_SWEEP_STATUSES,
        stderr=stderr_text,
    )
    fault = (
        _parse_scheduled_fault(payload["fault"], f"{context}.fault", stderr=stderr_text)
        if "fault" in payload
        else None
    )
    triggered_fault = (
        _parse_triggered_fault(
            payload["triggered_fault"],
            f"{context}.triggered_fault",
            stderr=stderr_text,
        )
        if "triggered_fault" in payload
        else None
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        payload, context, stderr=stderr_text
    )
    next_commands = _parse_optional_next_commands(payload, context, stderr=stderr_text)

    return SweepResult(
        ok=(returncode == 0 and outcome == "all_passed" and status == "all_passed"),
        outcome=outcome,
        status=status,
        duration_ms=duration_ms,
        faults_tested=_require_int(
            payload, "faults_tested", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(payload, "reason", context, stderr=stderr_text),
        fault=fault,
        triggered_fault=triggered_fault,
        trace_out=_optional_str_field(payload, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            payload, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        faults_fired=_parse_scheduled_faults(
            payload, "faults_fired", context, stderr=stderr_text
        ),
        deadlocks=_parse_deadlocks(payload, context, stderr=stderr_text),
        coverage_features=_require_int(
            payload, "coverage_features", context, stderr=stderr_text, minimum=0
        ),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
    )


def fuzz(
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    seed: int | None = None,
    max_iterations: int | None = None,
    initial_seeds: int | None = None,
    max_faults: int | None = None,
    fault_kinds: Sequence[FaultKind | str] = (),
    fault_policy: FaultPolicyInput | None = None,
    max_preemptions: int | None = None,
    yield_budget: int | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> FuzzResult:
    """Run ``pgsim fuzz --json`` and return a typed :class:`FuzzResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON output) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_int_bound("seed", seed, minimum=0, maximum=_MAX_U64)
    _validate_int_bound("max_iterations", max_iterations, minimum=1)
    _validate_int_bound("initial_seeds", initial_seeds, minimum=0)
    _validate_int_bound("max_faults", max_faults, minimum=0)
    parsed_fault_kinds = _parse_enum_sequence("fault_kinds", fault_kinds, FaultKind)
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    _validate_int_bound(
        "max_preemptions", max_preemptions, minimum=0, maximum=MAX_WORKER_ID
    )
    _validate_int_bound("yield_budget", yield_budget, minimum=1)
    validated_trace_out = _validate_optional_trace_out(trace_out)

    cmd = _start_cli_command("fuzz", upstream=upstream, binary=binary)
    if seed is not None:
        cmd.extend(["--seed", str(seed)])
    if max_iterations is not None:
        cmd.extend(["--max-iterations", str(max_iterations)])
    if initial_seeds is not None:
        cmd.extend(["--initial-seeds", str(initial_seeds)])
    if max_faults is not None:
        cmd.extend(["--max-faults", str(max_faults)])
    for kind in parsed_fault_kinds:
        cmd.extend(["--fault-kind", kind])
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    if max_preemptions is not None:
        cmd.extend(["--max-preemptions", str(max_preemptions)])
    if yield_budget is not None:
        cmd.extend(["--yield-budget", str(yield_budget)])
    _append_common_tail(
        cmd,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend(["--json", "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim fuzz"
    outcome, duration_ms = _validate_envelope_header(
        payload, expected_command="fuzz", returncode=returncode, stderr=stderr_text
    )
    status = _validate_status(
        payload,
        expected_command="fuzz",
        outcome=outcome,
        valid_statuses=_VALID_FUZZ_STATUSES,
        stderr=stderr_text,
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        payload, context, stderr=stderr_text
    )
    evolution_input = (
        _parse_evolution_input(payload["input"], f"{context}.input", stderr=stderr_text)
        if "input" in payload
        else None
    )
    next_commands = _parse_optional_next_commands(payload, context, stderr=stderr_text)

    return FuzzResult(
        ok=(returncode == 0 and outcome == "all_passed" and status == "all_passed"),
        outcome=outcome,
        status=status,
        duration_ms=duration_ms,
        runs_executed=_require_int(
            payload, "runs_executed", context, stderr=stderr_text, minimum=0
        ),
        runs_attempted=_require_int(
            payload, "runs_attempted", context, stderr=stderr_text, minimum=0
        ),
        corpus_size=_optional_int_field(
            payload, "corpus_size", context, stderr=stderr_text, minimum=0
        ),
        total_features=_require_int(
            payload, "total_features", context, stderr=stderr_text, minimum=0
        ),
        run_index=_optional_int_field(
            payload, "run_index", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(payload, "reason", context, stderr=stderr_text),
        input=evolution_input,
        trace_out=_optional_str_field(payload, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            payload, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        faults_fired=_parse_scheduled_faults(
            payload, "faults_fired", context, stderr=stderr_text
        ),
        deadlocks=_parse_deadlocks(payload, context, stderr=stderr_text),
        choices=_parse_choice_decisions(payload, "choices", context, stderr=stderr_text),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
    )


def shrink(
    trace_path: str | os.PathLike[str],
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    yield_budget: int | None = None,
    fault_policy: FaultPolicyInput | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> ShrinkResult:
    """Run ``pgsim shrink --json`` and return a typed :class:`ShrinkResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. When the input trace fails
    to reproduce (``outcome == "not_reproduced"`` with non-zero exit), returns ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    validated_trace = _validate_trace_path(trace_path)
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_int_bound("yield_budget", yield_budget, minimum=1)
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    validated_trace_out = _validate_optional_trace_out(trace_out)

    cmd = _start_cli_command("shrink", upstream=upstream, binary=binary)
    if yield_budget is not None:
        cmd.extend(["--yield-budget", str(yield_budget)])
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    _append_common_tail(
        cmd,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend([validated_trace, "--json", "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim shrink"
    outcome, duration_ms = _validate_envelope_header(
        payload, expected_command="shrink", returncode=returncode, stderr=stderr_text
    )
    if outcome not in _VALID_SHRINK_OUTCOMES:
        raise SidecarProtocolError(
            f"{context}: unexpected outcome {outcome!r}",
            stderr=stderr_text,
        )
    reproduced = _require_bool(payload, "reproduced", context, stderr=stderr_text)
    if (outcome == "reproduced") != reproduced:
        raise SidecarProtocolError(
            f"{context}: outcome {outcome!r} contradicts reproduced={reproduced}",
            stderr=stderr_text,
        )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        payload, context, stderr=stderr_text
    )
    next_commands = _parse_optional_next_commands(payload, context, stderr=stderr_text)

    return ShrinkResult(
        ok=(returncode == 0 and outcome == "reproduced" and reproduced),
        outcome=outcome,
        reproduced=reproduced,
        duration_ms=duration_ms,
        initial_size=_require_int(
            payload, "initial_size", context, stderr=stderr_text, minimum=0
        ),
        final_size=_require_int(
            payload, "final_size", context, stderr=stderr_text, minimum=0
        ),
        evaluations=_require_int(
            payload, "evaluations", context, stderr=stderr_text, minimum=0
        ),
        workers=_parse_workers(payload, "workers", context, stderr=stderr_text),
        faults=_parse_scheduled_faults(payload, "faults", context, stderr=stderr_text),
        preemptions=_parse_preemptions(
            payload, "preemptions", context, stderr=stderr_text
        ),
        choices=_parse_choice_decisions(payload, "choices", context, stderr=stderr_text),
        trace_out=_optional_str_field(payload, "trace_out", context, stderr=stderr_text),
        next_commands=next_commands,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
    )
