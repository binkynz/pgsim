//! `pgsim fuzz` subcommand running wire-coverage-guided evolutionary search via an external
//! harness command.

use std::{num::NonZeroUsize, path::Path, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{fault, ids, policy},
    fuzz,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, trace_io};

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

        let ext_harness = harness::ExternalHarness::new(parsed.command, parsed.upstream)
            .with_reset_sql(parsed.reset_sql);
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
        let shrunk = Self::maybe_auto_shrink(
            auto_shrink,
            &session,
            &fuzz_outcome,
            fault_policy,
            trace_out.as_deref(),
        )
        .await?;

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            (trace_out.as_deref(), &upstream),
            (&fuzz_outcome, runs_attempted),
            (harness_diag, shrunk),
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

    async fn maybe_auto_shrink(
        auto_shrink: bool,
        session: &harness::HarnessSession,
        fuzz_outcome: &fuzz::FuzzOutcome,
        fault_policy: fault::FaultPolicy,
        trace_out: Option<&Path>,
    ) -> Result<Option<output::ShrunkSummaryJson>, error::CliError> {
        if !auto_shrink {
            return Ok(None);
        }

        match fuzz_outcome {
            fuzz::FuzzOutcome::FailureFound { input, outcome, .. } => {
                let recorded = &outcome.broker.trace;
                let _initial_path = trace_io::write_optional_atomic(trace_out, recorded)?;
                let summary = super::shrink::run_auto_shrink(
                    session,
                    recorded,
                    input.yield_budget,
                    fault_policy,
                    trace_out,
                )
                .await?;

                Ok(Some(summary))
            }
            _ => Ok(None),
        }
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        (trace_out, upstream): (Option<&Path>, &proxy_config::UpstreamEndpoint),
        (fuzz_outcome, runs_attempted): (&fuzz::FuzzOutcome, usize),
        (harness, shrunk): (
            output::HarnessDiagnosticsJson,
            Option<output::ShrunkSummaryJson>,
        ),
    ) -> Result<ExitCode, error::CliError> {
        let write_initial = shrunk.is_none();

        match fuzz_outcome {
            fuzz::FuzzOutcome::AllPassed {
                runs_executed,
                corpus_size,
                coverage_features,
                ..
            } => {
                let data = output::FuzzAllPassedData {
                    runs_executed: *runs_executed,
                    runs_attempted,
                    corpus_size: *corpus_size,
                    coverage_features: *coverage_features,
                    observed_site_count: 0,
                    faults_fired: Vec::new(),
                    deadlocks: Vec::new(),
                    choices: Vec::new(),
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
                let written = if write_initial {
                    trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?
                } else {
                    trace_out.map(|p| p.display().to_string())
                };
                let saved = output::SavedTraceJson::from_optional(written, upstream);
                let (trace_out, next_commands) = output::SavedTraceJson::into_parts(saved);
                let data = output::FuzzFailureFoundData {
                    runs_executed: run_index.saturating_add(1),
                    runs_attempted,
                    coverage_features: *coverage_features,
                    run_index: *run_index,
                    reason: reason.clone(),
                    input: Box::new(input.clone()),
                    observed_site_count: outcome.broker.observed_sites.len(),
                    faults_fired: outcome.broker.faults_fired.clone(),
                    deadlocks: outcome.broker.deadlocks.clone(),
                    choices: outcome.broker.choices.clone(),
                    harness,
                    trace_out,
                    next_commands,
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
