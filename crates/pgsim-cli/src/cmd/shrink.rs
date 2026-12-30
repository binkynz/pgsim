//! `pgsim shrink` subcommand minimizing a failing `.trace` v1 file via `ddmin`.

use std::{cell::RefCell, collections::BTreeMap, path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{
        choice, error as core_error, fault, ids,
        policy::{self, coverage},
        shrink, trace,
    },
    shrink as shrink_runner,
};
use pgsim_proxy::{config as proxy_config, error as proxy_error};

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
    /// Shared external harness flags (`--upstream`, `--reset-sql`, `--trace-out`, `--json`, `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

enum ShrinkVerdict {
    Reproduced {
        initial_size: usize,
        final_size: usize,
        evaluations: usize,
        minimal: shrink::ShrinkCandidate,
        trace_out: Option<String>,
    },
    NotReproduced {
        initial_size: usize,
        evaluations: usize,
    },
}

struct ShrinkEvalCtx<'a> {
    session: &'a harness::HarnessSession,
    best_trace: &'a RefCell<Option<(usize, trace::Trace)>>,
    seed: ids::Seed,
    yield_budget: ids::YieldBudget,
    fault_policy: fault::FaultPolicy,
    lock_observation: proxy_config::LockObservationMode,
}

impl ShrinkCmd {
    /// Loads the input trace, verifies it reproduces, minimizes `(faults, preemptions, choices,
    /// workers)` via [`shrink_runner::run`], optionally persists the minimal trace, and emits the
    /// JSON envelope.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.harness.json;
        let started = Instant::now();
        let (command, upstream_ep, reset_sql, trace_out_path) = self.harness.parse_command()?;
        let upstream = upstream_ep.clone();
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw)?;
        let initial = shrink::ShrinkCandidate::from_trace(&recorded);
        let initial_size = initial.size();
        let fault_policy = self.fault_policy.to_fault_policy();
        let ext_harness =
            harness::ExternalHarness::new(command, upstream_ep).with_reset_sql(reset_sql);
        let session = harness::HarnessSession::new(ext_harness);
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
        let best_trace: RefCell<Option<(usize, trace::Trace)>> = RefCell::new(None);
        let eval_ctx = ShrinkEvalCtx {
            session: &session,
            best_trace: &best_trace,
            seed,
            yield_budget: self.yield_budget,
            fault_policy,
            lock_observation,
        };

        let initial_eval = Self::evaluate_candidate(&eval_ctx, &initial).await;
        session.check_interrupted()?;
        let initial_eval = initial_eval?;

        if matches!(initial_eval, shrink::TestOutcome::PassedOrIrrelevant) {
            let verdict = ShrinkVerdict::NotReproduced {
                initial_size,
                evaluations: 1,
            };

            return Self::finish_verdict(formatting, started.elapsed(), &upstream, verdict);
        }

        let evaluations = RefCell::new(1usize);
        let run_result = shrink_runner::run(initial, |candidate| {
            let eval_ctx = &eval_ctx;
            let evaluations = &evaluations;

            async move {
                *evaluations.borrow_mut() += 1;

                Self::evaluate_candidate(eval_ctx, &candidate).await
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
                        trace_io::write_optional_atomic(trace_out_path.as_deref(), &trace_record)
                {
                    tracing::warn!(%write_err, "failed to write partial shrink trace");
                }
                return Err(err);
            }
        };
        let trace_out = match best_trace.into_inner() {
            Some((_size, trace_record)) => {
                trace_io::write_optional_atomic(trace_out_path.as_deref(), &trace_record)?
            }
            None => None,
        };
        let verdict = ShrinkVerdict::Reproduced {
            initial_size: report.initial_size,
            final_size: report.final_size,
            evaluations: evaluations.into_inner(),
            minimal: report.minimal,
            trace_out,
        };

        Self::finish_verdict(formatting, started.elapsed(), &upstream, verdict)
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
        let max_preemptions =
            ids::PreemptionBound(u32::try_from(candidate.preemptions().len()).unwrap_or(u32::MAX));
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
        let sched_policy = coverage::CoveragePolicy::new(&input, ids::EstimatedSteps::DEFAULT);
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
            // Recorded as `Pct` because `evaluate_candidate` drives `CoveragePolicy` (which does
            // not consume relation locks).
            mode: policy::ExplorationMode::Pct,
            policy: sched_policy,
            fault_injector: fault_plan,
            choice_oracle,
            lock_observation: ctx.lock_observation,
        };

        let result = match ctx.session.run_spec_raw(spec).await {
            Ok(res) => res,
            Err(err) if Self::is_divergence_error(&err) => {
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

    const fn is_divergence_error(err: &error::CliError) -> bool {
        matches!(
            err,
            error::CliError::Proxy(proxy_error::ProxyError::Core(
                core_error::CoreError::ChoiceDiverged { .. }
                    | core_error::CoreError::ScheduleDiverged { .. }
            ))
        )
    }

    fn finish_verdict(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        upstream: &pgsim_proxy::config::UpstreamEndpoint,
        verdict: ShrinkVerdict,
    ) -> Result<ExitCode, error::CliError> {
        let (payload, exit_code) = match verdict {
            ShrinkVerdict::Reproduced {
                initial_size,
                final_size,
                evaluations,
                minimal,
                trace_out,
            } => (
                output::ShrinkOutputJson::Reproduced {
                    initial_size,
                    final_size,
                    evaluations,
                    workers: minimal.workers().iter().copied().collect(),
                    faults: minimal.faults().to_vec(),
                    preemptions: minimal.preemptions().to_vec(),
                    choices: minimal.choices().to_vec(),
                    saved_trace: output::SavedTraceJson::from_optional(trace_out, upstream),
                },
                ExitCode::SUCCESS,
            ),
            ShrinkVerdict::NotReproduced {
                initial_size,
                evaluations,
            } => (
                output::ShrinkOutputJson::NotReproduced {
                    initial_size,
                    evaluations,
                },
                ExitCode::from(error::EXIT_DOMAIN_FAILURE),
            ),
        };
        let envelope =
            output::CommandEnvelope::new("shrink", payload.outcome_label(), elapsed, payload);

        formatting.write(&envelope)?;

        Ok(exit_code)
    }
}
