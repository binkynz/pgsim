//! `pgsim fuzz` subcommand running wire-coverage-guided evolutionary search via an external
//! harness command.

use std::{num::NonZeroUsize, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{fault, ids, policy},
    fuzz,
};

use crate::{args, error, harness, output};

/// Arguments for `pgsim fuzz`.
#[derive(Debug, Args)]
pub(crate) struct FuzzCmd {
    /// Master deterministic RNG seed deriving corpus sampling and mutations.
    #[arg(long, default_value_t = 0)]
    pub(crate) seed: u64,
    /// Maximum number of evolutionary iterations attempted (must be >= 1).
    #[arg(long, default_value_t = policy::coverage::DEFAULT_MAX_ITERATIONS)]
    pub(crate) max_iterations: NonZeroUsize,
    /// Number of initial clean zero-fault seed runs before mutations begin.
    #[arg(long, default_value_t = policy::coverage::DEFAULT_INITIAL_SEEDS)]
    pub(crate) initial_seeds: usize,
    /// Maximum number of scheduled faults injected in a single mutated run (`0` disables fault
    /// mutation).
    #[arg(long, default_value_t = policy::coverage::DEFAULT_MAX_FAULTS_PER_RUN.get())]
    pub(crate) max_faults: usize,
    /// Repeatable fault classes eligible for mutation (defaults to all built-in fault kinds).
    #[arg(long = "fault-kind", value_enum)]
    pub(crate) fault_kinds: Vec<args::FaultKindArg>,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = args::FaultPolicyArg::Strict)]
    pub(crate) fault_policy: args::FaultPolicyArg,
    /// Upper bound on mutated PCT priority-change point counts.
    #[arg(long, default_value_t = policy::coverage::DEFAULT_MAX_PREEMPTION_BOUND.get())]
    pub(crate) max_preemptions: u32,
    /// Upper bound on mutated consecutive-step yield budgets (must be >= 1).
    #[arg(long, default_value_t = ids::YieldBudget::DEFAULT)]
    pub(crate) yield_budget: ids::YieldBudget,
    /// Minimize the failing trace by dropping faults, preemptions, choices, and workers. Pass
    /// `--trace-out` to persist the minimized file (overwrites only when strictly smaller).
    #[arg(long)]
    pub(crate) auto_shrink: bool,
    /// Shared external harness flags (`--upstream`, `--setup-sql`, `--reset-sql`, `--trace-out`,
    /// `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

impl FuzzCmd {
    /// Runs wire-coverage-guided evolutionary search until the iteration budget expires or an
    /// invariant violation occurs.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let fault_policy = self.fault_policy.to_fault_policy();
        let cfg = self.build_config(fault_policy);
        let auto_shrink = self.auto_shrink;
        let parsed = self.harness.parse_command()?;
        let upstream = parsed.upstream.clone();
        let trace_out = parsed.trace_out;

        let clock = parsed.clock.resolve()?;
        let tls = parsed.tls.resolve(&parsed.upstream)?;
        let ext_harness = harness::ExternalHarness::new(parsed.command, parsed.upstream)
            .with_reset_sql(parsed.reset_sql)
            .with_attribution(parsed.attribution)
            .with_clock(clock)
            .with_tls(tls);
        ext_harness
            .run_setup_sql(parsed.setup_sql.as_deref())
            .await?;
        let session = harness::HarnessSession::new(ext_harness);
        let fuzzer = fuzz::CoverageGuidedRunner::new(cfg);

        let result = fuzzer
            .run_async(
                |plan| session.run_fuzz_plan(plan),
                |_outcome| {
                    let status = session.evaluate_last_child();

                    async move { status }
                },
            )
            .await;

        let runs_attempted = session.runs_started();
        let fuzz_outcome = session.finish(result)?;
        let harness_diag = session.take_failure_diagnostics();
        let (shrunk, saved_trace) = match &fuzz_outcome {
            fuzz::FuzzOutcome::FailureFound { input, outcome, .. } => {
                let auto_shrink = auto_shrink.then_some(super::shrink::AutoShrinkConfig {
                    yield_budget: input.yield_budget,
                    fault_policy,
                });
                super::shrink::finalize_failing_run(
                    &session,
                    &outcome.broker.trace,
                    auto_shrink,
                    trace_out.as_deref(),
                    &upstream,
                )
                .await?
            }
            _ => (None, None),
        };

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            (&fuzz_outcome, runs_attempted),
            (harness_diag, shrunk, saved_trace),
        )
    }

    fn build_config(
        &self,
        fault_policy: fault::FaultPolicy,
    ) -> policy::coverage::CoverageGuidedConfig {
        let fault_kinds = args::FaultKindArg::resolve_all(self.fault_kinds.clone());
        let fuzz_faults = match NonZeroUsize::new(self.max_faults) {
            Some(max_per_run) => {
                policy::coverage::FuzzFaults::up_to_per_run(max_per_run, fault_kinds)
            }
            None => policy::coverage::FuzzFaults::Disabled,
        };
        let fault_cfg = policy::coverage::FaultMutationConfig::new()
            .with_faults(fuzz_faults)
            .with_fault_policy(fault_policy);
        let schedule_cfg = policy::coverage::ScheduleMutationConfig::new()
            .with_max_preemption_bound(ids::PreemptionBound(self.max_preemptions))
            .with_max_yield_budget(self.yield_budget);

        policy::coverage::CoverageGuidedConfig::new(ids::Seed(self.seed))
            .with_max_iterations(self.max_iterations)
            .with_initial_seeds(self.initial_seeds)
            .with_fault(fault_cfg)
            .with_schedule(schedule_cfg)
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        (fuzz_outcome, runs_attempted): (&fuzz::FuzzOutcome, usize),
        (harness, shrunk, saved_trace): (
            output::HarnessDiagnosticsJson,
            Option<output::ShrunkSummaryJson>,
            Option<output::SavedTraceJson>,
        ),
    ) -> Result<ExitCode, error::CliError> {
        match fuzz_outcome {
            fuzz::FuzzOutcome::AllPassed {
                runs_executed,
                corpus_size,
                coverage_features,
                ..
            } => {
                let mut summary = output::RunSummaryJson::default();
                summary.metrics.coverage_features = *coverage_features;
                let data = output::FuzzAllPassedData {
                    runs_executed: *runs_executed,
                    runs_attempted,
                    corpus_size: *corpus_size,
                    summary,
                };
                let envelope = output::CommandEnvelope::new("fuzz", "all_passed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            fuzz::FuzzOutcome::FailureFound {
                run_index,
                input,
                outcome,
                reason,
                coverage_features,
                ..
            } => {
                let mut summary = output::RunSummaryJson::from_broker(&outcome.broker);
                summary.metrics.coverage_features = *coverage_features;
                let data = output::FuzzFailureFoundData {
                    runs_executed: run_index.saturating_add(1),
                    runs_attempted,
                    run_index: *run_index,
                    reason: reason.clone(),
                    input: Box::new(input.clone()),
                    summary,
                    harness,
                    saved_trace,
                    shrunk,
                };
                let envelope = output::CommandEnvelope::new("fuzz", "failure_found", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
            _ => Err(error::CliError::UnexpectedOutcome { command: "fuzz" }),
        }
    }
}
