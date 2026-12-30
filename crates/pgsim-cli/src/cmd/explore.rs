//! `pgsim explore` subcommand combining bounded `any()` choice trees with lock-driven DPOR.

use std::{num::NonZeroUsize, path::Path, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{choice, ids, policy::dpor},
    explore,
};

use crate::{args, error, harness, output, trace_io};

/// Arguments for `pgsim explore`.
#[derive(Debug, Args)]
pub(crate) struct ExploreCmd {
    /// Maximum choice decision depth expanded into sibling branches.
    #[arg(long, default_value_t = choice::DEFAULT_MAX_CHOICE_DEPTH)]
    pub(crate) max_choice_depth: usize,
    /// Maximum number of choice-tree runs yielded by the outer explorer (must be >= 1).
    #[arg(long, default_value_t = choice::DEFAULT_MAX_CHOICE_RUNS)]
    pub(crate) max_choice_runs: NonZeroUsize,
    /// Optional preemption bound for the inner lock-driven DPOR explorer.
    #[arg(long)]
    pub(crate) max_preemptions: Option<u32>,
    /// Maximum number of DPOR schedules explored per choice tape (must be >= 1).
    #[arg(long, default_value_t = dpor::DEFAULT_MAX_DPOR_RUNS)]
    pub(crate) max_dpor_runs: NonZeroUsize,
    /// Maximum scheduling steps permitted per DPOR execution (must be >= 1).
    #[arg(long, default_value_t = dpor::DEFAULT_MAX_DPOR_STEPS)]
    pub(crate) max_steps: NonZeroUsize,
    /// Shared external harness flags (`--upstream`, `--reset-sql`, `--trace-out`, `--json`, `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

impl ExploreCmd {
    /// Explores bounded `any()` choice trees and lock-driven DPOR schedules, stopping at the
    /// first invariant violation.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.harness.json;
        let started = Instant::now();
        let upstream = self.harness.upstream.clone();
        let choice_bounds = choice::ChoiceBounds::new(self.max_choice_depth, self.max_choice_runs);
        let dpor_cfg = dpor::DporConfig::new(self.max_dpor_runs)
            .with_max_preemptions(self.max_preemptions.map(ids::PreemptionBound))
            .with_max_steps(self.max_steps);
        let ext_harness =
            harness::ExternalHarness::new(self.harness.command, self.harness.upstream)?
                .with_reset_sql(self.harness.reset_sql);
        let session = harness::HarnessSession::new(ext_harness);
        let explorer = explore::BoundedExhaustiveRunner::new(
            explore::BoundedExhaustiveConfig::new(choice_bounds, dpor_cfg),
        );

        let result = explorer
            .run_async(
                |plan| session.run_dpor_plan(plan),
                |_outcome| {
                    let status = session.evaluate_last_child();

                    async move { status }
                },
            )
            .await
            .map_err(error::CliError::from);

        let explore_outcome = session.finish(result)?;
        let failure_diag = session.take_failure_diagnostics();

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            self.harness.trace_out.as_deref(),
            &upstream,
            &explore_outcome,
            failure_diag,
        )
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        trace_out: Option<&Path>,
        upstream: &pgsim_proxy::config::UpstreamEndpoint,
        explore_outcome: &explore::BoundedExhaustiveOutcome,
        failure_diag: output::HarnessDiagnosticsJson,
    ) -> Result<ExitCode, error::CliError> {
        let (written_trace, exit_code) = match explore_outcome {
            explore::BoundedExhaustiveOutcome::FailureFound { outcome, .. } => (
                trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?,
                ExitCode::from(error::EXIT_DOMAIN_FAILURE),
            ),
            explore::BoundedExhaustiveOutcome::AllPassed { .. } => (None, ExitCode::SUCCESS),
            _ => return Err(error::CliError::UnexpectedOutcome { command: "explore" }),
        };

        let next_commands = written_trace
            .as_deref()
            .map(|path| output::NextCommandsJson::for_trace(path, upstream));
        let payload =
            Self::build_json_dto(explore_outcome, written_trace, failure_diag, next_commands);
        let outcome_label = payload.status.clone();
        let envelope = output::CommandEnvelope::new("explore", outcome_label, elapsed, payload);

        formatting.write(&envelope)?;

        Ok(exit_code)
    }

    fn build_json_dto(
        explore_outcome: &explore::BoundedExhaustiveOutcome,
        trace_out: Option<String>,
        harness: output::HarnessDiagnosticsJson,
        next_commands: Option<output::NextCommandsJson>,
    ) -> output::ExploreOutputJson {
        match explore_outcome {
            explore::BoundedExhaustiveOutcome::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
            } => output::ExploreOutputJson {
                status: "all_passed".to_owned(),
                runs_executed: *runs_executed,
                pruned_branches: Some(*pruned_branches),
                diverged_branches: Some(*diverged_branches),
                run_index: None,
                reason: None,
                choices: Vec::new(),
                trace_out,
                observed_site_count: 0,
                deadlocks: Vec::new(),
                coverage_features: 0,
                harness: output::HarnessDiagnosticsJson::default(),
                next_commands: None,
            },
            explore::BoundedExhaustiveOutcome::FailureFound {
                run_index,
                choices,
                outcome,
                reason,
            } => output::ExploreOutputJson {
                status: "failure_found".to_owned(),
                runs_executed: run_index.saturating_add(1),
                pruned_branches: None,
                diverged_branches: None,
                run_index: Some(*run_index),
                reason: Some(reason.clone()),
                choices: choices.clone(),
                trace_out,
                observed_site_count: outcome.broker.observed_sites.len(),
                deadlocks: outcome.broker.deadlocks.clone(),
                coverage_features: outcome.broker.coverage.len(),
                harness,
                next_commands,
            },
            _ => output::ExploreOutputJson {
                status: "unknown".to_owned(),
                runs_executed: 0,
                pruned_branches: None,
                diverged_branches: None,
                run_index: None,
                reason: None,
                choices: Vec::new(),
                trace_out,
                observed_site_count: 0,
                deadlocks: Vec::new(),
                coverage_features: 0,
                harness,
                next_commands,
            },
        }
    }
}
