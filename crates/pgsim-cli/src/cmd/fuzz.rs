//! `pgsim fuzz` subcommand running wire-coverage-guided evolutionary search via an external
//! harness command.

use std::{num::NonZeroUsize, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{ids, policy},
    fuzz,
};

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
    /// Maximum number of scheduled faults injected in a single mutated run.
    #[arg(long, default_value_t = policy::coverage::DEFAULT_MAX_FAULTS_PER_RUN)]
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
    /// Shared external harness flags (`--upstream`, `--reset-sql`, `--trace-out`, `--json`, `--`).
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
        let _ = self.harness.json;
        let started = Instant::now();
        let upstream = self.harness.upstream.clone();
        let fault_policy = self.fault_policy.to_fault_policy();
        let fault_kinds = args::FaultKindArg::resolve_all(self.fault_kinds);
        let fault_cfg = policy::coverage::FaultMutationConfig::new()
            .with_max_faults_per_run(self.max_faults)
            .with_fault_kinds(fault_kinds)
            .with_fault_policy(fault_policy);
        let schedule_cfg = policy::coverage::ScheduleMutationConfig::new()
            .with_max_preemption_bound(ids::PreemptionBound(self.max_preemptions))
            .with_max_yield_budget(self.yield_budget);
        let cfg = policy::coverage::CoverageGuidedConfig::new(ids::Seed(self.seed))
            .with_max_iterations(self.max_iterations)
            .with_initial_seeds(self.initial_seeds)
            .with_fault(fault_cfg)
            .with_schedule(schedule_cfg);

        let ext_harness =
            harness::ExternalHarness::new(self.harness.command, self.harness.upstream)?
                .with_reset_sql(self.harness.reset_sql);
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
        let failure_diag = session.take_failure_diagnostics();

        let elapsed = started.elapsed();
        let trace_out = self.harness.trace_out.as_deref();
        let (written_trace, exit_code) = match &fuzz_outcome {
            fuzz::CoverageGuidedOutcome::FailureFound { outcome, .. } => (
                trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?,
                ExitCode::from(error::EXIT_DOMAIN_FAILURE),
            ),
            fuzz::CoverageGuidedOutcome::AllPassed { .. } => (None, ExitCode::SUCCESS),
            _ => return Err(error::CliError::UnexpectedOutcome { command: "fuzz" }),
        };

        let next_commands = written_trace
            .as_deref()
            .map(|path| output::NextCommandsJson::for_trace(path, &upstream));
        let payload = Self::build_json_dto(
            &fuzz_outcome,
            runs_attempted,
            written_trace,
            failure_diag,
            next_commands,
        );
        let outcome_label = payload.status.clone();
        let envelope = output::CommandEnvelope::new("fuzz", outcome_label, elapsed, payload);

        formatting.write(&envelope)?;

        Ok(exit_code)
    }

    fn build_json_dto(
        fuzz_outcome: &fuzz::CoverageGuidedOutcome,
        runs_attempted: usize,
        trace_out: Option<String>,
        harness: output::HarnessDiagnosticsJson,
        next_commands: Option<output::NextCommandsJson>,
    ) -> output::FuzzOutputJson {
        match fuzz_outcome {
            fuzz::CoverageGuidedOutcome::AllPassed {
                runs_executed,
                corpus_size,
                total_features,
                ..
            } => output::FuzzOutputJson {
                status: "all_passed".to_owned(),
                runs_executed: *runs_executed,
                runs_attempted,
                corpus_size: Some(*corpus_size),
                total_features: *total_features,
                run_index: None,
                reason: None,
                input: None,
                trace_out,
                observed_site_count: 0,
                faults_fired: Vec::new(),
                deadlocks: Vec::new(),
                choices: Vec::new(),
                harness: output::HarnessDiagnosticsJson::default(),
                next_commands: None,
            },
            fuzz::CoverageGuidedOutcome::FailureFound {
                run_index,
                input,
                outcome,
                reason,
                total_features,
            } => output::FuzzOutputJson {
                status: "failure_found".to_owned(),
                runs_executed: run_index.saturating_add(1),
                runs_attempted,
                corpus_size: None,
                total_features: *total_features,
                run_index: Some(*run_index),
                reason: Some(reason.clone()),
                input: Some(input.clone()),
                trace_out,
                observed_site_count: outcome.broker.observed_sites.len(),
                faults_fired: outcome.broker.faults_fired.clone(),
                deadlocks: outcome.broker.deadlocks.clone(),
                choices: outcome.broker.choices.clone(),
                harness,
                next_commands,
            },
            _ => output::FuzzOutputJson {
                status: "unknown".to_owned(),
                runs_executed: 0,
                runs_attempted,
                corpus_size: None,
                total_features: 0,
                run_index: None,
                reason: None,
                input: None,
                trace_out,
                observed_site_count: 0,
                faults_fired: Vec::new(),
                deadlocks: Vec::new(),
                choices: Vec::new(),
                harness,
                next_commands,
            },
        }
    }
}
