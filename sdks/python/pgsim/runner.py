"""Zero-dependency typed runners for ``pgsim explore``, ``sweep``, ``fuzz``, ``shrink``, ``replay``, and ``verify``."""

from __future__ import annotations

import os
from collections.abc import Mapping, Sequence

from ._runner_decode import (
    _extract_envelope_data,
    _optional_int_field,
    _optional_str_field,
    _parse_choice_decisions,
    _parse_deadlocks,
    _parse_evolution_input,
    _parse_harness_diagnostics,
    _parse_optional_next_commands,
    _parse_optional_shrunk_summary,
    _parse_preemptions,
    _parse_scheduled_fault,
    _parse_scheduled_faults,
    _parse_triggered_fault,
    _parse_verify_result,
    _parse_workers,
    _require_int,
    _require_str,
)
from ._runner_exec import (
    _append_clock_args,
    _append_common_tail,
    _append_external_fault_args,
    _append_tls_args,
    _format_worker_arg,
    _parse_enum_sequence,
    _parse_fingerprints,
    _parse_optional_attribution,
    _parse_optional_fault_policy,
    _run_cli_json,
    _start_cli_command,
    _validate_clock_args,
    _validate_external_fault_specs,
    _validate_extra_args,
    _validate_int_bound,
    _validate_optional_sql,
    _validate_optional_trace_out,
    _validate_timeout_arg,
    _validate_tls_args,
    _validate_trace_path,
)
from .errors import SidecarProtocolError
from ._runner_types import (
    ChoiceDecision,
    EvolutionInput,
    ExploreDivergence,
    ExploreResult,
    FuzzResult,
    NextCommands,
    PreemptionPoint,
    ReplayResult,
    ScheduledFault,
    ShrinkResult,
    ShrunkSummary,
    SweepResult,
    TriggeredFault,
    VerifyEntryResult,
    VerifyResult,
    VerifyTraceStatus,
    _VALID_EXPLORE_OUTCOMES,
    _VALID_FUZZ_OUTCOMES,
    _VALID_REPLAY_OUTCOMES,
    _VALID_SHRINK_OUTCOMES,
    _VALID_SWEEP_OUTCOMES,
)
from .types import (
    AttributionModeInput,
    DivergenceMode,
    DivergenceModeInput,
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
    UpstreamTlsModeInput,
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
    "ReplayResult",
    "ScheduledFault",
    "ShrinkResult",
    "ShrunkSummary",
    "SweepResult",
    "TriggeredFault",
    "VerifyEntryResult",
    "VerifyResult",
    "VerifyTraceStatus",
    "explore",
    "fuzz",
    "replay",
    "shrink",
    "sweep",
    "verify",
]


def _validate_bool_flag(name: str, value: bool) -> None:
    if not isinstance(value, bool):
        raise TypeError(f"{name} must be a bool, got {type(value).__name__}")


def _positional_trace_path_arg(trace_path: str) -> str:
    if trace_path.startswith("-"):
        return f"./{trace_path}"
    return trace_path


def _validate_outcome_exit_code(
    context: str,
    outcome: str,
    *,
    pass_outcome: str,
    returncode: int,
    stderr: str,
) -> None:
    if outcome == pass_outcome:
        if returncode != 0:
            raise SidecarProtocolError(
                f"{context}: outcome {outcome!r} expects exit code 0, got {returncode}",
                stderr=stderr,
            )
        return
    if returncode == 0:
        raise SidecarProtocolError(
            f"{context}: outcome {outcome!r} expects non-zero exit code, got 0",
            stderr=stderr,
        )


def explore(
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    max_choice_runs: int | None = None,
    max_choice_depth: int | None = None,
    max_dpor_runs: int | None = None,
    max_preemptions: int | None = None,
    max_steps: int | None = None,
    divergence: ExploreDivergenceInput | None = None,
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    auto_shrink: bool = False,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> ExploreResult:
    """Run ``pgsim explore`` and return a typed :class:`ExploreResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON envelope) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_bool_flag("auto_shrink", auto_shrink)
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
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    validated_trace_out = _validate_optional_trace_out(trace_out)
    validated_external_faults = _validate_external_fault_specs(external_faults)
    _validate_optional_sql("setup_sql", setup_sql)
    _validate_optional_sql("reset_sql", reset_sql)

    cmd = _start_cli_command("explore", upstream=upstream, binary=binary)
    if setup_sql is not None:
        cmd.extend(["--setup-sql", setup_sql])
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
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    if auto_shrink:
        cmd.append("--auto-shrink")
    if validated_trace_out is not None:
        cmd.extend(["--trace-out", validated_trace_out])
    cmd.extend(validated_extra)
    cmd.extend(["--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim explore"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="explore",
        valid_outcomes=_VALID_EXPLORE_OUTCOMES,
        returncode=returncode,
        stderr=stderr_text,
    )
    _validate_outcome_exit_code(
        context, outcome, pass_outcome="all_passed", returncode=returncode, stderr=stderr_text
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        data, context, stderr=stderr_text
    )
    next_commands = _parse_optional_next_commands(data, context, stderr=stderr_text)
    shrunk = _parse_optional_shrunk_summary(data, context, stderr=stderr_text)

    return ExploreResult(
        ok=(returncode == 0 and outcome == "all_passed"),
        outcome=outcome,
        duration_ms=duration_ms,
        runs_executed=_require_int(
            data, "runs_executed", context, stderr=stderr_text, minimum=0
        ),
        pruned_branches=_optional_int_field(
            data, "pruned_branches", context, stderr=stderr_text, minimum=0
        ),
        diverged_branches=_optional_int_field(
            data, "diverged_branches", context, stderr=stderr_text, minimum=0
        ),
        run_index=_optional_int_field(
            data, "run_index", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(data, "reason", context, stderr=stderr_text),
        choices=_parse_choice_decisions(data, "choices", context, stderr=stderr_text),
        trace_out=_optional_str_field(data, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            data, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        deadlocks=_parse_deadlocks(data, context, stderr=stderr_text),
        coverage_features=_require_int(
            data, "coverage_features", context, stderr=stderr_text, minimum=0
        ),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        shrunk=shrunk,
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
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    sampling: SamplingStrategyInput | None = None,
    include_tx_control: bool = False,
    max_faults: int | None = None,
    auto_shrink: bool = False,
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> SweepResult:
    """Run ``pgsim sweep`` and return a typed :class:`SweepResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON envelope) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_bool_flag("include_tx_control", include_tx_control)
    _validate_bool_flag("auto_shrink", auto_shrink)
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
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    parsed_sampling = (
        SamplingStrategy.coerce(sampling).value if sampling is not None else None
    )
    worker_tokens = [_format_worker_arg(worker) for worker in workers]
    validated_external_faults = _validate_external_fault_specs(external_faults)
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
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    if parsed_sampling is not None:
        cmd.extend(["--sampling", parsed_sampling])
    if include_tx_control:
        cmd.append("--include-tx-control")
    if max_faults is not None:
        cmd.extend(["--max-faults", str(max_faults)])
    if auto_shrink:
        cmd.append("--auto-shrink")
    _append_common_tail(
        cmd,
        setup_sql=setup_sql,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend(["--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim sweep"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="sweep",
        valid_outcomes=_VALID_SWEEP_OUTCOMES,
        returncode=returncode,
        stderr=stderr_text,
    )
    _validate_outcome_exit_code(
        context, outcome, pass_outcome="all_passed", returncode=returncode, stderr=stderr_text
    )
    fault = (
        _parse_scheduled_fault(data["fault"], f"{context}.fault", stderr=stderr_text)
        if "fault" in data
        else None
    )
    triggered_fault = (
        _parse_triggered_fault(
            data["triggered_fault"],
            f"{context}.triggered_fault",
            stderr=stderr_text,
        )
        if "triggered_fault" in data
        else None
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        data, context, stderr=stderr_text
    )
    next_commands = _parse_optional_next_commands(data, context, stderr=stderr_text)
    shrunk = _parse_optional_shrunk_summary(data, context, stderr=stderr_text)

    return SweepResult(
        ok=(returncode == 0 and outcome == "all_passed"),
        outcome=outcome,
        duration_ms=duration_ms,
        faults_tested=_require_int(
            data, "faults_tested", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(data, "reason", context, stderr=stderr_text),
        fault=fault,
        triggered_fault=triggered_fault,
        trace_out=_optional_str_field(data, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            data, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        faults_fired=_parse_scheduled_faults(
            data, "faults_fired", context, stderr=stderr_text
        ),
        deadlocks=_parse_deadlocks(data, context, stderr=stderr_text),
        coverage_features=_require_int(
            data, "coverage_features", context, stderr=stderr_text, minimum=0
        ),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        shrunk=shrunk,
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
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    max_preemptions: int | None = None,
    yield_budget: int | None = None,
    auto_shrink: bool = False,
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> FuzzResult:
    """Run ``pgsim fuzz`` and return a typed :class:`FuzzResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON envelope) are returned with ``ok=False``. Raises
    :class:`SidecarError`, :class:`SidecarProtocolError`, or :class:`ProtocolMismatchError` on
    spawn failure, timeout, CLI error envelopes, schema mismatches, or malformed JSON output.
    """
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_bool_flag("auto_shrink", auto_shrink)
    _validate_int_bound("seed", seed, minimum=0, maximum=_MAX_U64)
    _validate_int_bound("max_iterations", max_iterations, minimum=1)
    _validate_int_bound("initial_seeds", initial_seeds, minimum=0)
    _validate_int_bound("max_faults", max_faults, minimum=0)
    parsed_fault_kinds = _parse_enum_sequence("fault_kinds", fault_kinds, FaultKind)
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    _validate_int_bound(
        "max_preemptions", max_preemptions, minimum=0, maximum=MAX_WORKER_ID
    )
    _validate_int_bound("yield_budget", yield_budget, minimum=1)
    validated_external_faults = _validate_external_fault_specs(external_faults)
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
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    if max_preemptions is not None:
        cmd.extend(["--max-preemptions", str(max_preemptions)])
    if yield_budget is not None:
        cmd.extend(["--yield-budget", str(yield_budget)])
    if auto_shrink:
        cmd.append("--auto-shrink")
    _append_common_tail(
        cmd,
        setup_sql=setup_sql,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend(["--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim fuzz"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="fuzz",
        valid_outcomes=_VALID_FUZZ_OUTCOMES,
        returncode=returncode,
        stderr=stderr_text,
    )
    _validate_outcome_exit_code(
        context, outcome, pass_outcome="all_passed", returncode=returncode, stderr=stderr_text
    )
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        data, context, stderr=stderr_text
    )
    evolution_input = (
        _parse_evolution_input(data["input"], f"{context}.input", stderr=stderr_text)
        if "input" in data
        else None
    )
    next_commands = _parse_optional_next_commands(data, context, stderr=stderr_text)
    shrunk = _parse_optional_shrunk_summary(data, context, stderr=stderr_text)

    return FuzzResult(
        ok=(returncode == 0 and outcome == "all_passed"),
        outcome=outcome,
        duration_ms=duration_ms,
        runs_executed=_require_int(
            data, "runs_executed", context, stderr=stderr_text, minimum=0
        ),
        runs_attempted=_require_int(
            data, "runs_attempted", context, stderr=stderr_text, minimum=0
        ),
        corpus_size=_optional_int_field(
            data, "corpus_size", context, stderr=stderr_text, minimum=0
        ),
        coverage_features=_require_int(
            data, "coverage_features", context, stderr=stderr_text, minimum=0
        ),
        run_index=_optional_int_field(
            data, "run_index", context, stderr=stderr_text, minimum=0
        ),
        reason=_optional_str_field(data, "reason", context, stderr=stderr_text),
        input=evolution_input,
        trace_out=_optional_str_field(data, "trace_out", context, stderr=stderr_text),
        observed_site_count=_require_int(
            data, "observed_site_count", context, stderr=stderr_text, minimum=0
        ),
        faults_fired=_parse_scheduled_faults(
            data, "faults_fired", context, stderr=stderr_text
        ),
        deadlocks=_parse_deadlocks(data, context, stderr=stderr_text),
        choices=_parse_choice_decisions(data, "choices", context, stderr=stderr_text),
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        next_commands=next_commands,
        shrunk=shrunk,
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
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> ShrinkResult:
    """Run ``pgsim shrink`` and return a typed :class:`ShrinkResult`.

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
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    validated_trace_out = _validate_optional_trace_out(trace_out)
    validated_external_faults = _validate_external_fault_specs(external_faults)

    cmd = _start_cli_command("shrink", upstream=upstream, binary=binary)
    if yield_budget is not None:
        cmd.extend(["--yield-budget", str(yield_budget)])
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    _append_common_tail(
        cmd,
        setup_sql=setup_sql,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend([_positional_trace_path_arg(validated_trace), "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim shrink"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="shrink",
        valid_outcomes=_VALID_SHRINK_OUTCOMES,
        returncode=returncode,
        stderr=stderr_text,
    )
    _validate_outcome_exit_code(
        context, outcome, pass_outcome="reproduced", returncode=returncode, stderr=stderr_text
    )
    initial_size = _require_int(data, "initial_size", context, stderr=stderr_text, minimum=0)
    evaluations = _require_int(data, "evaluations", context, stderr=stderr_text, minimum=0)

    if outcome == "not_reproduced":
        return ShrinkResult(
            ok=False,
            outcome=outcome,
            duration_ms=duration_ms,
            initial_size=initial_size,
            final_size=None,
            evaluations=evaluations,
            workers=(),
            faults=(),
            preemptions=(),
            choices=(),
            trace_out=None,
            next_commands=None,
            returncode=returncode,
            stderr=stderr_text,
            raw=payload,
        )

    next_commands = _parse_optional_next_commands(data, context, stderr=stderr_text)
    return ShrinkResult(
        ok=(returncode == 0 and outcome == "reproduced"),
        outcome=outcome,
        duration_ms=duration_ms,
        initial_size=initial_size,
        final_size=_require_int(data, "final_size", context, stderr=stderr_text, minimum=0),
        evaluations=evaluations,
        workers=_parse_workers(data, "workers", context, stderr=stderr_text),
        faults=_parse_scheduled_faults(data, "faults", context, stderr=stderr_text),
        preemptions=_parse_preemptions(data, "preemptions", context, stderr=stderr_text),
        choices=_parse_choice_decisions(data, "choices", context, stderr=stderr_text),
        trace_out=_optional_str_field(data, "trace_out", context, stderr=stderr_text),
        next_commands=next_commands,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
    )


def replay(
    trace_path: str | os.PathLike[str],
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str,
    divergence: DivergenceModeInput | None = None,
    fault_policy: FaultPolicyInput | None = None,
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    trace_out: str | os.PathLike[str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    env: Mapping[str, str] | None = None,
    binary: str | None = None,
    timeout: float = 120.0,
) -> ReplayResult:
    """Run one-shot ``pgsim replay <trace> -- <cmd>`` and return a typed :class:`ReplayResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. Domain failures (non-zero
    exit with a valid ``schema_version=1`` JSON envelope reporting ``outcome == "failed"``) are
    returned with ``ok=False``. Raises :class:`SidecarError`, :class:`SidecarProtocolError`, or
    :class:`ProtocolMismatchError` on spawn failure, timeout, divergence/CLI error envelopes,
    schema mismatches, or malformed JSON output.
    """
    validated_trace = _validate_trace_path(trace_path)
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    parsed_divergence = (
        DivergenceMode.coerce(divergence).value if divergence is not None else None
    )
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    validated_trace_out = _validate_optional_trace_out(trace_out)
    validated_external_faults = _validate_external_fault_specs(external_faults)

    cmd = _start_cli_command("replay", upstream=upstream, binary=binary)
    if parsed_divergence is not None:
        cmd.extend(["--divergence", parsed_divergence])
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    _append_common_tail(
        cmd,
        setup_sql=setup_sql,
        reset_sql=reset_sql,
        trace_out=validated_trace_out,
        extra_args=validated_extra,
    )
    cmd.extend([_positional_trace_path_arg(validated_trace), "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    context = "pgsim replay"
    outcome, duration_ms, data = _extract_envelope_data(
        payload,
        expected_command="replay",
        valid_outcomes=_VALID_REPLAY_OUTCOMES,
        returncode=returncode,
        stderr=stderr_text,
    )
    _validate_outcome_exit_code(
        context, outcome, pass_outcome="passed", returncode=returncode, stderr=stderr_text
    )
    observed_site_count = _require_int(
        data, "observed_site_count", context, stderr=stderr_text, minimum=0
    )
    faults_fired = _parse_scheduled_faults(
        data, "faults_fired", context, stderr=stderr_text
    )
    deadlocks = _parse_deadlocks(data, context, stderr=stderr_text)
    choices = _parse_choice_decisions(data, "choices", context, stderr=stderr_text)
    coverage_features = _require_int(
        data, "coverage_features", context, stderr=stderr_text, minimum=0
    )

    if outcome == "passed":
        return ReplayResult(
            ok=True,
            outcome=outcome,
            reason=None,
            observed_site_count=observed_site_count,
            faults_fired=faults_fired,
            deadlocks=deadlocks,
            choices=choices,
            coverage_features=coverage_features,
            trace_out=None,
            next_commands=None,
            harness_stdout_tail=None,
            harness_stderr_tail=None,
            harness_exit_code=None,
            duration_ms=duration_ms,
            returncode=returncode,
            stderr=stderr_text,
            raw=payload,
        )

    reason = _require_str(data, "reason", context, stderr=stderr_text, non_empty=False)
    stdout_tail, harness_stderr_tail, exit_code = _parse_harness_diagnostics(
        data, context, stderr=stderr_text
    )
    result_trace_out = _optional_str_field(data, "trace_out", context, stderr=stderr_text)
    next_commands = _parse_optional_next_commands(data, context, stderr=stderr_text)

    return ReplayResult(
        ok=False,
        outcome=outcome,
        reason=reason,
        observed_site_count=observed_site_count,
        faults_fired=faults_fired,
        deadlocks=deadlocks,
        choices=choices,
        coverage_features=coverage_features,
        trace_out=result_trace_out,
        next_commands=next_commands,
        harness_stdout_tail=stdout_tail,
        harness_stderr_tail=harness_stderr_tail,
        harness_exit_code=exit_code,
        duration_ms=duration_ms,
        returncode=returncode,
        stderr=stderr_text,
        raw=payload,
    )


def verify(
    trace_dir: str | os.PathLike[str],
    command: NonEmptyCommand | Sequence[str],
    *,
    upstream: PostgresEndpoint | str | None = None,
    setup_sql: str | None = None,
    reset_sql: str | None = None,
    fault_policy: FaultPolicyInput | None = None,
    attribution: AttributionModeInput | None = None,
    clock_initial_us: int | None = None,
    clock_step_us: int | None = None,
    upstream_tls: UpstreamTlsModeInput | None = None,
    upstream_ca_cert: str | os.PathLike[str] | None = None,
    client_tls_cert: str | os.PathLike[str] | None = None,
    client_tls_key: str | os.PathLike[str] | None = None,
    external_faults: Sequence[str] = (),
    divergence: DivergenceModeInput | None = None,
    fail_fast: bool = False,
    binary: str | None = None,
    env: Mapping[str, str] | None = None,
    extra_args: Sequence[str] = (),
    cwd: str | os.PathLike[str] | None = None,
    timeout: float = 120.0,
) -> VerifyResult:
    """Run ``pgsim verify <trace_dir> -- <cmd>`` and return a typed :class:`VerifyResult`.

    Caller-provided ``env`` entries are overlaid onto ``os.environ``. When ``upstream`` is
    omitted, ``pgsim`` falls back to ``DATABASE_URL`` from the child environment.

    Exit code handling matches the ``pgsim verify`` CLI contract:

    - exit ``0`` with ``outcome == "passed"`` returns :class:`VerifyResult` with ``ok=True``.
    - exit ``1`` with ``outcome == "failed"`` (invariant failures only) returns
      :class:`VerifyResult` with ``ok=False``.
    - exit ``3`` with ``outcome == "failed"`` and at least one ``diverged`` or ``error`` entry
      returns :class:`VerifyResult` with ``ok=False`` and ``returncode=3``.
    - exit ``2`` (invalid usage, missing/empty/malformed trace directory) and exit ``3`` with
      an ``outcome == "error"`` envelope raise :class:`SidecarError`.
    - any contradictory or unexpected exit code raises :class:`SidecarProtocolError`
      (or :class:`ProtocolMismatchError` on schema version mismatch).
    """
    validated_dir = _validate_trace_path(trace_dir, name="trace_dir")
    harness_cmd = NonEmptyCommand.coerce(command)
    validated_extra = _validate_extra_args(extra_args)
    _validate_timeout_arg(timeout)
    _validate_bool_flag("fail_fast", fail_fast)
    parsed_fault_policy = _parse_optional_fault_policy(fault_policy)
    parsed_attribution = _parse_optional_attribution(attribution)
    _validate_clock_args(clock_initial_us, clock_step_us)
    parsed_tls, ca_cert, client_cert, client_key = _validate_tls_args(
        upstream_tls=upstream_tls,
        upstream_ca_cert=upstream_ca_cert,
        client_tls_cert=client_tls_cert,
        client_tls_key=client_tls_key,
    )
    parsed_divergence = (
        DivergenceMode.coerce(divergence).value if divergence is not None else None
    )
    validated_external_faults = _validate_external_fault_specs(external_faults)

    cmd = _start_cli_command("verify", upstream=upstream, binary=binary)
    if parsed_fault_policy is not None:
        cmd.extend(["--fault-policy", parsed_fault_policy])
    if parsed_attribution is not None:
        cmd.extend(["--attribution", parsed_attribution])
    _append_clock_args(
        cmd, clock_initial_us=clock_initial_us, clock_step_us=clock_step_us
    )
    _append_tls_args(
        cmd,
        upstream_tls=parsed_tls,
        upstream_ca_cert=ca_cert,
        client_tls_cert=client_cert,
        client_tls_key=client_key,
    )
    _append_external_fault_args(cmd, validated_external_faults)
    if parsed_divergence is not None:
        cmd.extend(["--divergence", parsed_divergence])
    if fail_fast:
        cmd.append("--fail-fast")
    _append_common_tail(
        cmd,
        setup_sql=setup_sql,
        reset_sql=reset_sql,
        trace_out=None,
        extra_args=validated_extra,
    )
    cmd.extend([_positional_trace_path_arg(validated_dir), "--", *harness_cmd])

    returncode, payload, stderr_text = _run_cli_json(cmd, env=env, cwd=cwd, timeout=timeout)
    return _parse_verify_result(payload, returncode=returncode, stderr=stderr_text)
