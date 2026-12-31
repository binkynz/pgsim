//! `pgsim shrink` subcommand minimizing a failing `.trace` v1 file via `ddmin`.

use std::{
    cell::RefCell,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Instant,
};

use clap::Args;
use pgsim::{
    core::{choice, effect, fault, ids, policy, shrink, trace},
    shrink as shrink_runner,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, trace_io};

/// Arguments for `pgsim shrink`.
#[derive(Debug, Args)]
#[command(after_help = "\
Minimizes the failing trace by dropping faults, preemptions, choices, and workers.
`bounded_exhaustive`/DPOR traces use `ShrinkScheduleMode::StickyFromFirstWorker` (saving
`mode: \"scripted\"`), while other modes use `CoveragePct` (`mode: \"pct\"`); re-shrinking a
previously shrunk trace therefore drops back to `WaitOnly` lock observation.")]
pub(crate) struct ShrinkCmd {
    /// Path to the failing `.trace` v1 JSON file to minimize.
    pub(crate) trace_path: PathBuf,
    /// Consecutive-step yield budget preventing spin-poller starvation (must be >= 1).
    #[arg(long, default_value_t = ids::YieldBudget::DEFAULT)]
    pub(crate) yield_budget: ids::YieldBudget,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = args::FaultPolicyArg::Strict)]
    pub(crate) fault_policy: args::FaultPolicyArg,
    /// Shared external harness flags (`--upstream`, `--setup-sql`, `--reset-sql`, `--trace-out`,
    /// `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

/// Internal result produced by running 4-stage `ddmin` against a [`harness::HarnessSession`].
enum ShrinkVerdict {
    /// The initial failure reproduced and delta debugging completed.
    Reproduced {
        /// Size of the initial candidate before shrinking.
        initial_size: usize,
        /// Size of the minimized candidate after shrinking.
        final_size: usize,
        /// Total number of harness evaluations executed during shrinking.
        evaluations: usize,
        /// Minimized reproducing candidate.
        minimal: shrink::ShrinkCandidate,
        /// Path written to `--trace-out`, if persisted.
        trace_out: Option<String>,
    },
    /// The initial failure did not reproduce during verification.
    NotReproduced {
        /// Size of the initial candidate before shrinking.
        initial_size: usize,
        /// Total number of harness evaluations executed before stopping.
        evaluations: usize,
    },
}

/// Whether the caller has already written the original failing trace to `--trace-out`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InitialTraceState {
    /// The original failing trace is already on disk at `trace_out_path`.
    AlreadyWritten,
    /// `trace_out_path` has not been written yet and should receive `recorded` if no smaller
    /// trace is produced.
    NotWritten,
}

struct ShrinkEvalCtx<'a> {
    session: &'a harness::HarnessSession,
    best_trace: &'a RefCell<Option<(usize, trace::Trace)>>,
    seed: ids::Seed,
    yield_budget: ids::YieldBudget,
    fault_policy: fault::FaultPolicy,
    lock_observation: proxy_config::LockObservationMode,
    schedule_mode: shrink::ShrinkScheduleMode,
    external_faults: effect::ExternalFaultPlan,
}

/// Configuration for optional `--auto-shrink` minimization after a failing run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct AutoShrinkConfig {
    /// Consecutive-step yield budget used while evaluating shrink candidates.
    pub(crate) yield_budget: ids::YieldBudget,
    /// Fault-gating policy used while evaluating shrink candidates.
    pub(crate) fault_policy: fault::FaultPolicy,
}

/// Harness diagnostics, optional shrink summary, and optional saved trace metadata bundled for
/// failing command outcome emission.
pub(super) struct FailureContext {
    pub(super) harness: output::HarnessDiagnosticsJson,
    pub(super) shrunk: Option<output::ShrunkSummaryJson>,
    pub(super) saved_trace: Option<output::SavedTraceJson>,
}

impl FailureContext {
    pub(super) fn into_parts(
        self,
        reason: String,
    ) -> (output::FailureTailJson, Option<output::ShrunkSummaryJson>) {
        (
            output::FailureTailJson {
                reason,
                harness: self.harness,
                saved_trace: self.saved_trace,
            },
            self.shrunk,
        )
    }
}

/// Persists `recorded` to `trace_out` (when set), optionally runs delta-debugging auto-shrink
/// (overwriting `trace_out` only when a strictly smaller reproducing trace is captured), and
/// returns `(shrunk_summary, saved_trace)` for the command's JSON envelope.
pub(crate) async fn finalize_failing_run(
    session: &harness::HarnessSession,
    recorded: &trace::Trace,
    auto_shrink: Option<AutoShrinkConfig>,
    trace_out: Option<&Path>,
    upstream: &proxy_config::UpstreamEndpoint,
) -> Result<
    (
        Option<output::ShrunkSummaryJson>,
        Option<output::SavedTraceJson>,
    ),
    error::CliError,
> {
    let written = trace_io::write_optional_atomic(trace_out, recorded)?;
    let shrunk = match auto_shrink {
        Some(cfg) => Some(
            run_auto_shrink(
                session,
                recorded,
                cfg.yield_budget,
                cfg.fault_policy,
                trace_out,
            )
            .await?,
        ),
        None => None,
    };
    let saved_trace = output::SavedTraceJson::from_optional(written, upstream);

    Ok((shrunk, saved_trace))
}

/// Minimizes `recorded` against an existing `session` for `--auto-shrink` in `explore`, `sweep`,
/// and `fuzz`, overwriting `trace_out_path` only when a strictly smaller reproducing trace is
/// captured.
async fn run_auto_shrink(
    session: &harness::HarnessSession,
    recorded: &trace::Trace,
    yield_budget: ids::YieldBudget,
    fault_policy: fault::FaultPolicy,
    trace_out_path: Option<&Path>,
) -> Result<output::ShrunkSummaryJson, error::CliError> {
    let verdict = run_core(
        session,
        recorded,
        yield_budget,
        fault_policy,
        trace_out_path,
        InitialTraceState::AlreadyWritten,
    )
    .await?;

    let summary = match verdict {
        ShrinkVerdict::Reproduced {
            initial_size,
            final_size,
            evaluations,
            minimal,
            ..
        } => output::ShrunkSummaryJson::Reproduced(output::ShrunkCandidateJson {
            initial_size,
            final_size,
            evaluations,
            workers: minimal.workers().iter().copied().collect(),
            faults: minimal.faults().to_vec(),
            preemptions: minimal.preemptions().to_vec(),
            choices: minimal.choices().to_vec(),
        }),
        ShrinkVerdict::NotReproduced {
            initial_size,
            evaluations,
        } => output::ShrunkSummaryJson::NotReproduced(output::ShrunkNotReproducedJson {
            initial_size,
            evaluations,
        }),
    };

    Ok(summary)
}

async fn run_core(
    session: &harness::HarnessSession,
    recorded: &trace::Trace,
    yield_budget: ids::YieldBudget,
    fault_policy: fault::FaultPolicy,
    trace_out_path: Option<&Path>,
    initial_trace_state: InitialTraceState,
) -> Result<ShrinkVerdict, error::CliError> {
    let initial = shrink::ShrinkCandidate::from_trace(recorded);
    let initial_size = initial.size();
    let seed = recorded.seed();
    // Relation locks are only consulted when the input trace came from BoundedExhaustive.
    // `BoundedExhaustive` traces use `StickyFromFirstWorker` (recording
    // `ExplorationMode::Scripted`), while other modes use `CoveragePolicy`
    // (`ExplorationMode::Pct`). Re-shrinking a previously shrunk trace therefore drops back to
    // `WaitOnly` (relation locks are not consumed by either shrink replay mode).
    let lock_observation = match recorded.mode() {
        policy::ExplorationMode::BoundedExhaustive => {
            proxy_config::LockObservationMode::WaitAndRelationLocks
        }
        _ => proxy_config::LockObservationMode::WaitOnly,
    };
    let schedule_mode = shrink::ShrinkScheduleMode::from_trace(recorded);
    let session_external_faults = session.external_faults();
    let external_faults = if session_external_faults.is_empty() {
        recorded.to_external_fault_plan()?
    } else {
        session_external_faults
    };
    let best_trace: RefCell<Option<(usize, trace::Trace)>> = RefCell::new(None);
    let eval_ctx = ShrinkEvalCtx {
        session,
        best_trace: &best_trace,
        seed,
        yield_budget,
        fault_policy,
        lock_observation,
        schedule_mode,
        external_faults,
    };

    let initial_eval = evaluate_candidate(&eval_ctx, &initial).await;
    session.check_interrupted()?;
    let initial_eval = initial_eval?;

    if matches!(initial_eval, shrink::TestOutcome::PassedOrIrrelevant) {
        return Ok(ShrinkVerdict::NotReproduced {
            initial_size,
            evaluations: 1,
        });
    }

    let evaluations = RefCell::new(1usize);
    let run_result = shrink_runner::run(initial, |candidate| {
        let eval_ctx = &eval_ctx;
        let evaluations = &evaluations;

        async move {
            *evaluations.borrow_mut() += 1;

            evaluate_candidate(eval_ctx, &candidate).await
        }
    })
    .await
    .map_err(error::CliError::from);

    let report = match session.finish(run_result) {
        Ok(report) => report,
        Err(err) => {
            if matches!(err, error::CliError::Interrupted { .. })
                && let Some((_size, trace_record)) = best_trace.into_inner()
                && let Err(write_err) =
                    trace_io::write_optional_atomic(trace_out_path, &trace_record)
            {
                tracing::warn!(%write_err, "failed to write partial shrink trace");
            }
            return Err(err);
        }
    };
    let trace_out = if report.final_size < report.initial_size {
        match best_trace.into_inner() {
            Some((_size, trace_record)) => {
                trace_io::write_optional_atomic(trace_out_path, &trace_record)?
            }
            None => None,
        }
    } else {
        match initial_trace_state {
            InitialTraceState::AlreadyWritten => {
                trace_out_path.map(|path| path.display().to_string())
            }
            InitialTraceState::NotWritten => {
                trace_io::write_optional_atomic(trace_out_path, recorded)?
            }
        }
    };

    Ok(ShrinkVerdict::Reproduced {
        initial_size: report.initial_size,
        final_size: report.final_size,
        evaluations: evaluations.into_inner(),
        minimal: report.minimal,
        trace_out,
    })
}

async fn evaluate_candidate(
    ctx: &ShrinkEvalCtx<'_>,
    candidate: &shrink::ShrinkCandidate,
) -> Result<shrink::TestOutcome, error::CliError> {
    if candidate.workers().is_empty() {
        return Ok(shrink::TestOutcome::PassedOrIrrelevant);
    }

    let run_index = ctx.session.next_run_index();
    let (sched_policy, recorded_mode) = ctx.schedule_mode.build_policy(
        ctx.seed,
        ctx.yield_budget,
        ids::EstimatedSteps::DEFAULT,
        candidate,
    );
    let fault_plan = fault::FaultPlan::new(candidate.faults().to_vec(), ctx.fault_policy);
    let choice_oracle = Some(Box::new(choice::SparseChoices::new(candidate.choices()))
        as Box<dyn choice::ChoiceOracle + Send>);
    let workers: Vec<ids::WorkerId> = candidate.workers().iter().copied().collect();
    let spec = harness::HarnessRunSpec {
        meta: harness::HarnessRunMeta {
            run_index,
            phase: harness::HarnessPhase::Shrink,
            workers: Some(workers),
        },
        seed: ctx.seed,
        mode: recorded_mode,
        policy: sched_policy,
        fault_injector: fault_plan,
        choice_oracle,
        lock_observation: ctx.lock_observation,
        clock: ctx.session.clock(),
        external_faults: ctx.external_faults.clone(),
    };

    let result = match ctx.session.run_spec_raw(spec).await {
        Ok(res) => res,
        Err(err) if err.is_divergence() => {
            return Ok(shrink::TestOutcome::PassedOrIrrelevant);
        }
        Err(err) => return Err(err),
    };

    if result.status.success() {
        return Ok(shrink::TestOutcome::PassedOrIrrelevant);
    }

    let size = candidate.size();
    let mut best = ctx.best_trace.borrow_mut();

    if best
        .as_ref()
        .is_none_or(|(best_size, _)| size <= *best_size)
    {
        *best = Some((size, result.sim.broker.trace));
    }

    Ok(shrink::TestOutcome::ReproducesFailure)
}

impl ShrinkCmd {
    /// Loads the input trace, verifies it reproduces, minimizes `(faults, preemptions, choices,
    /// workers)` via [`shrink_runner::run`], optionally persists the minimal trace, and emits the
    /// JSON envelope.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let recorded = trace_io::read_and_parse(&self.trace_path)?;
        let fault_policy = self.fault_policy.to_fault_policy();
        let prepared = self
            .harness
            .parse_command()?
            .build_session(Some(&recorded))
            .await?;
        let verdict = run_core(
            &prepared.session,
            &recorded,
            self.yield_budget,
            fault_policy,
            prepared.trace_out.as_deref(),
            InitialTraceState::NotWritten,
        )
        .await?;

        Self::finish_verdict(formatting, started.elapsed(), &prepared.upstream, verdict)
    }

    fn finish_verdict(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        upstream: &proxy_config::UpstreamEndpoint,
        verdict: ShrinkVerdict,
    ) -> Result<ExitCode, error::CliError> {
        match verdict {
            ShrinkVerdict::Reproduced {
                initial_size,
                final_size,
                evaluations,
                minimal,
                trace_out,
            } => {
                let saved_trace = output::SavedTraceJson::from_optional(trace_out, upstream);
                let data = output::ShrinkReproducedData {
                    candidate: output::ShrunkCandidateJson {
                        initial_size,
                        final_size,
                        evaluations,
                        workers: minimal.workers().iter().copied().collect(),
                        faults: minimal.faults().to_vec(),
                        preemptions: minimal.preemptions().to_vec(),
                        choices: minimal.choices().to_vec(),
                    },
                    saved_trace,
                };
                let envelope = output::CommandEnvelope::new("shrink", "reproduced", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            ShrinkVerdict::NotReproduced {
                initial_size,
                evaluations,
            } => {
                let data = output::ShrinkNotReproducedData {
                    attempt: output::ShrunkNotReproducedJson {
                        initial_size,
                        evaluations,
                    },
                };
                let envelope =
                    output::CommandEnvelope::new("shrink", "not_reproduced", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
        }
    }
}
