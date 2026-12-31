//! `pgsim shrink` subcommand minimizing a failing `.trace` v1 file via `ddmin`.

use std::{
    cell::RefCell,
    collections::BTreeMap,
    path::{Path, PathBuf},
    process::ExitCode,
    time::Instant,
};

use clap::Args;
use pgsim::{
    core::{
        choice, coordinator, error as core_error, fault, ids,
        policy::{self, coverage},
        shrink, trace,
    },
    shrink as shrink_runner,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, trace_io};

/// Arguments for `pgsim shrink`.
#[derive(Debug, Args)]
pub(crate) struct ShrinkCmd {
    /// Path to the failing `.trace` v1 JSON file to minimize.
    pub(crate) trace_path: PathBuf,
    /// Consecutive-step yield budget preventing spin-poller starvation (must be >= 1).
    #[arg(long, default_value_t = ids::YieldBudget::DEFAULT)]
    pub(crate) yield_budget: ids::YieldBudget,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = args::FaultPolicyArg::Strict)]
    pub(crate) fault_policy: args::FaultPolicyArg,
    /// Shared external harness flags (`--upstream`, `--reset-sql`, `--trace-out`, `--`).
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

/// Scheduling strategy used while evaluating shrink candidates.
///
/// Traces emitted by `BoundedExhaustive` (DPOR) carry a dummy `Seed(0)` rather than a PCT seed,
/// so evaluating them under [`coverage::CoveragePolicy`] injects unrelated PCT choices at step 0
/// and between preemption overrides. The [`Self::Sticky`] variant deterministically starts on the
/// trace's initial worker, applies explicit preemption overrides, and otherwise stays on the
/// previous runnable worker without introducing unrequested preemptions.
#[derive(Debug, Clone)]
enum ShrinkSchedulePolicy {
    /// Coverage-guided PCT fallback used for PCT / sweep / fuzz traces.
    Coverage(Box<coverage::CoveragePolicy>),
    /// Deterministic sticky override policy used for DPOR (`BoundedExhaustive`) traces.
    Sticky {
        /// First worker observed in the original failing trace, if any.
        first_worker: Option<ids::WorkerId>,
        /// Explicit per-step worker overrides retained in the candidate.
        preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId>,
    },
}

impl policy::Policy for ShrinkSchedulePolicy {
    fn exploration_mode(&self) -> policy::ExplorationMode {
        match self {
            Self::Coverage(inner) => inner.exploration_mode(),
            Self::Sticky { .. } => policy::ExplorationMode::Scripted,
        }
    }

    fn on_worker_registered(&mut self, worker: ids::WorkerId) {
        if let Self::Coverage(inner) = self {
            inner.on_worker_registered(worker);
        }
    }

    fn pick(
        &mut self,
        step: ids::StepIndex,
        runnable: &coordinator::NonEmptyWorkers,
        last_worker: Option<ids::WorkerId>,
    ) -> Result<ids::WorkerId, core_error::CoreError> {
        match self {
            Self::Coverage(inner) => inner.pick(step, runnable, last_worker),
            Self::Sticky {
                first_worker,
                preemption_overrides,
            } => {
                if let Some(&target) = preemption_overrides.get(&step)
                    && runnable.contains(target)
                {
                    return Ok(target);
                }

                if let Some(last) = last_worker
                    && runnable.contains(last)
                {
                    return Ok(last);
                }

                if step == ids::StepIndex(0)
                    && let Some(first) = *first_worker
                    && runnable.contains(first)
                {
                    return Ok(first);
                }

                Ok(runnable.first())
            }
        }
    }

    fn on_step_completed(&mut self, step: ids::StepIndex, worker: ids::WorkerId) {
        if let Self::Coverage(inner) = self {
            inner.on_step_completed(step, worker);
        }
    }
}

/// Strategy derived from the input trace mode for selecting [`ShrinkSchedulePolicy`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ShrinkScheduleMode {
    /// Use [`coverage::CoveragePolicy`] backed by the trace's PCT seed.
    CoveragePct,
    /// Use [`ShrinkSchedulePolicy::Sticky`] anchored on the first recorded step's worker.
    StickyFromFirstWorker(Option<ids::WorkerId>),
}

struct ShrinkEvalCtx<'a> {
    session: &'a harness::HarnessSession,
    best_trace: &'a RefCell<Option<(usize, trace::Trace)>>,
    seed: ids::Seed,
    yield_budget: ids::YieldBudget,
    fault_policy: fault::FaultPolicy,
    lock_observation: proxy_config::LockObservationMode,
    schedule_mode: ShrinkScheduleMode,
}

/// Minimizes `recorded` against an existing `session` for `--auto-shrink` in `explore`, `sweep`,
/// and `fuzz`, overwriting `trace_out_path` only when a strictly smaller reproducing trace is
/// captured.
pub(crate) async fn run_auto_shrink(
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
        } => output::ShrunkSummaryJson::Reproduced {
            initial_size,
            final_size,
            evaluations,
            workers: minimal.workers().iter().copied().collect(),
            faults: minimal.faults().to_vec(),
            preemptions: minimal.preemptions().to_vec(),
            choices: minimal.choices().to_vec(),
        },
        ShrinkVerdict::NotReproduced {
            initial_size,
            evaluations,
        } => output::ShrunkSummaryJson::NotReproduced {
            initial_size,
            evaluations,
        },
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
    // Because `evaluate_candidate` drives `CoveragePolicy` and records `ExplorationMode::Pct`,
    // re-shrinking a previously shrunk trace intentionally drops back to `WaitOnly` (relation
    // locks are not consumed by `CoveragePolicy`).
    let lock_observation = match recorded.mode() {
        policy::ExplorationMode::BoundedExhaustive => {
            proxy_config::LockObservationMode::WaitAndRelationLocks
        }
        _ => proxy_config::LockObservationMode::WaitOnly,
    };
    let schedule_mode = match recorded.mode() {
        policy::ExplorationMode::BoundedExhaustive => {
            let first_worker = recorded.events().iter().find_map(|event| match event {
                trace::TraceEvent::Step { worker, .. } => Some(*worker),
                _ => None,
            });
            ShrinkScheduleMode::StickyFromFirstWorker(first_worker)
        }
        _ => ShrinkScheduleMode::CoveragePct,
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
    let preemption_overrides: BTreeMap<ids::StepIndex, ids::WorkerId> = candidate
        .preemptions()
        .iter()
        .map(|pt| (pt.step, pt.next_worker))
        .collect();
    let (sched_policy, recorded_mode) = match ctx.schedule_mode {
        ShrinkScheduleMode::CoveragePct => {
            let max_preemptions = ids::PreemptionBound(
                u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX),
            );
            let choice_prefix: Vec<choice::ChoiceValue> =
                candidate.choices().iter().map(|c| c.value()).collect();
            let input = coverage::EvolutionInput::new(
                ctx.seed,
                max_preemptions,
                ctx.yield_budget,
                candidate.faults().to_vec(),
                choice_prefix,
                preemption_overrides,
            );

            (
                ShrinkSchedulePolicy::Coverage(Box::new(coverage::CoveragePolicy::new(
                    &input,
                    ids::EstimatedSteps::DEFAULT,
                ))),
                // Recorded as `Pct` because `CoveragePolicy` does not consume relation locks.
                policy::ExplorationMode::Pct,
            )
        }
        ShrinkScheduleMode::StickyFromFirstWorker(first_worker) => (
            ShrinkSchedulePolicy::Sticky {
                first_worker,
                preemption_overrides,
            },
            policy::ExplorationMode::Scripted,
        ),
    };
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
        let (command, upstream_ep, reset_sql, trace_out_path) = self.harness.parse_command()?;
        let upstream = upstream_ep.clone();
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw)?;
        let fault_policy = self.fault_policy.to_fault_policy();
        let ext_harness =
            harness::ExternalHarness::new(command, upstream_ep).with_reset_sql(reset_sql);
        let session = harness::HarnessSession::new(ext_harness);
        let verdict = run_core(
            &session,
            &recorded,
            self.yield_budget,
            fault_policy,
            trace_out_path.as_deref(),
            InitialTraceState::NotWritten,
        )
        .await?;

        Self::finish_verdict(formatting, started.elapsed(), &upstream, verdict)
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
                let saved = output::SavedTraceJson::from_optional(trace_out, upstream);
                let (trace_out, next_commands) = output::SavedTraceJson::into_parts(saved);
                let data = output::ShrinkReproducedData {
                    initial_size,
                    final_size,
                    evaluations,
                    workers: minimal.workers().iter().copied().collect(),
                    faults: minimal.faults().to_vec(),
                    preemptions: minimal.preemptions().to_vec(),
                    choices: minimal.choices().to_vec(),
                    trace_out,
                    next_commands,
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
                    initial_size,
                    evaluations,
                };
                let envelope =
                    output::CommandEnvelope::new("shrink", "not_reproduced", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
        }
    }
}
