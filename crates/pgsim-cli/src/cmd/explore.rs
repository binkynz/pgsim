//! `pgsim explore` subcommand combining bounded `any()` choice trees with lock-driven DPOR.

use std::{num::NonZeroUsize, path::Path, process::ExitCode, time::Instant};

use clap::{Args, ValueEnum};
use pgsim::{
    core::{choice, fault, ids, policy::dpor},
    explore,
};

use crate::{args, error, harness, output, trace_io};

/// CLI flag selecting how `pgsim explore` handles `ScheduleDiverged` during DPOR exploration.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum ExploreDivergenceArg {
    /// Abort exploration immediately on the first schedule divergence.
    #[default]
    FailFast,
    /// Record the branch as diverged and continue exploring remaining DPOR branches.
    SkipAndContinue,
}

impl ExploreDivergenceArg {
    /// Converts this CLI flag value into an [`explore::ExploreDivergence`].
    pub(crate) const fn to_divergence_policy(self) -> explore::ExploreDivergence {
        match self {
            Self::FailFast => explore::ExploreDivergence::FailFast,
            Self::SkipAndContinue => explore::ExploreDivergence::SkipAndContinue,
        }
    }
}

/// Arguments for `pgsim explore`.
#[derive(Debug, Args)]
pub(crate) struct ExploreCmd {
    /// Maximum choice decision depth expanded into sibling branches.
    #[arg(long, default_value_t = choice::DEFAULT_MAX_CHOICE_DEPTH)]
    pub(crate) max_choice_depth: usize,
    /// Maximum number of choice-tree runs yielded by the outer explorer (must be >= 1).
    #[arg(long, default_value_t = choice::DEFAULT_MAX_CHOICE_RUNS)]
    pub(crate) max_choice_runs: NonZeroUsize,
    /// Optional preemption bound for the inner lock-driven DPOR explorer (omitted is unbounded).
    #[arg(long)]
    pub(crate) max_preemptions: Option<u32>,
    /// Maximum number of DPOR schedules explored per choice tape (must be >= 1).
    #[arg(long, default_value_t = dpor::DEFAULT_MAX_DPOR_RUNS)]
    pub(crate) max_dpor_runs: NonZeroUsize,
    /// Maximum scheduling steps permitted per DPOR execution (must be >= 1).
    #[arg(long, default_value_t = dpor::DEFAULT_MAX_DPOR_STEPS)]
    pub(crate) max_steps: NonZeroUsize,
    /// Behavior when a DPOR execution diverges from the schedule prefix being replayed.
    #[arg(long, value_enum, default_value_t = ExploreDivergenceArg::FailFast)]
    pub(crate) divergence: ExploreDivergenceArg,
    /// Minimize the failing trace by dropping faults, preemptions, choices, and workers. Uses
    /// `YieldBudget::DEFAULT` and `FaultPolicy::strict()`; pass `--trace-out` to persist the
    /// minimized file (overwrites only when strictly smaller).
    #[arg(long)]
    pub(crate) auto_shrink: bool,
    /// Shared external harness flags (`--upstream`, `--setup-sql`, `--reset-sql`, `--trace-out`,
    /// `--`).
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
        let started = Instant::now();
        let parsed = self.harness.parse_command()?;
        let upstream = parsed.upstream.clone();
        let trace_out = parsed.trace_out;
        let choice_bounds = choice::ChoiceBounds::new(self.max_choice_depth, self.max_choice_runs);
        let dpor_cfg = dpor::DporConfig::new(self.max_dpor_runs)
            .with_max_preemptions(self.max_preemptions.map(ids::PreemptionBound))
            .with_max_steps(self.max_steps);
        let ext_harness = harness::ExternalHarness::new(parsed.command, parsed.upstream)
            .with_reset_sql(parsed.reset_sql);
        ext_harness
            .run_setup_sql(parsed.setup_sql.as_deref())
            .await?;
        let session = harness::HarnessSession::new(ext_harness);
        let explorer = explore::BoundedExhaustiveRunner::new(
            explore::BoundedExhaustiveConfig::new(choice_bounds, dpor_cfg)
                .with_divergence_policy(self.divergence.to_divergence_policy()),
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
        let shrunk = if self.auto_shrink {
            match &explore_outcome {
                explore::ExploreOutcome::FailureFound { outcome, .. } => {
                    let recorded = &outcome.broker.trace;
                    let _initial_path =
                        trace_io::write_optional_atomic(trace_out.as_deref(), recorded)?;
                    let summary = super::shrink::run_auto_shrink(
                        &session,
                        recorded,
                        ids::YieldBudget::DEFAULT,
                        fault::FaultPolicy::strict(),
                        trace_out.as_deref(),
                    )
                    .await?;
                    Some(summary)
                }
                _ => None,
            }
        } else {
            None
        };

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            (trace_out.as_deref(), &upstream),
            &explore_outcome,
            failure_diag,
            shrunk,
        )
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        (trace_out, upstream): (Option<&Path>, &pgsim_proxy::config::UpstreamEndpoint),
        explore_outcome: &explore::ExploreOutcome,
        harness: output::HarnessDiagnosticsJson,
        shrunk: Option<output::ShrunkSummaryJson>,
    ) -> Result<ExitCode, error::CliError> {
        let write_initial = shrunk.is_none();

        match explore_outcome {
            explore::ExploreOutcome::AllPassed {
                runs_executed,
                pruned_branches,
                diverged_branches,
            } => {
                let data = output::ExploreAllPassedData {
                    runs_executed: *runs_executed,
                    pruned_branches: *pruned_branches,
                    diverged_branches: *diverged_branches,
                    choices: Vec::new(),
                    observed_site_count: 0,
                    deadlocks: Vec::new(),
                    coverage_features: 0,
                };
                let envelope = output::CommandEnvelope::new("explore", "all_passed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            explore::ExploreOutcome::FailureFound {
                run_index,
                choices,
                outcome,
                reason,
                ..
            } => {
                let written = if write_initial {
                    trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?
                } else {
                    trace_out.map(|p| p.display().to_string())
                };
                let saved = output::SavedTraceJson::from_optional(written, upstream);
                let (trace_out, next_commands) = output::SavedTraceJson::into_parts(saved);
                let data = output::ExploreFailureFoundData {
                    runs_executed: run_index.saturating_add(1),
                    run_index: *run_index,
                    reason: reason.clone(),
                    choices: choices.clone(),
                    observed_site_count: outcome.broker.observed_sites.len(),
                    deadlocks: outcome.broker.deadlocks.clone(),
                    coverage_features: outcome.broker.coverage.len(),
                    harness,
                    trace_out,
                    next_commands,
                    shrunk,
                };
                let envelope =
                    output::CommandEnvelope::new("explore", "failure_found", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
            _ => Err(error::CliError::UnexpectedOutcome { command: "explore" }),
        }
    }
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;
    use crate::{Cli, Command};

    const UPSTREAM: &str = "postgres://postgres@127.0.0.1:1/postgres";

    fn parse_explore(extra: &[&str]) -> ExploreCmd {
        let mut argv = vec!["pgsim", "explore", "--upstream", UPSTREAM];
        argv.extend_from_slice(extra);
        argv.extend_from_slice(&["--", "true"]);

        let cli = Cli::try_parse_from(argv).unwrap();
        match cli.command {
            Command::Explore(cmd) => cmd,
            other => panic!("expected Explore command, got {other:?}"),
        }
    }

    #[test]
    fn divergence_flag_defaults_and_maps_all_variants() {
        let default_cmd = parse_explore(&[]);
        assert_eq!(default_cmd.divergence, ExploreDivergenceArg::FailFast);
        assert_eq!(
            default_cmd.divergence.to_divergence_policy(),
            explore::ExploreDivergence::FailFast
        );

        let fail_fast = parse_explore(&["--divergence", "fail_fast"]);
        assert_eq!(fail_fast.divergence, ExploreDivergenceArg::FailFast);
        assert_eq!(
            fail_fast.divergence.to_divergence_policy(),
            explore::ExploreDivergence::FailFast
        );

        let skip = parse_explore(&["--divergence", "skip_and_continue"]);
        assert_eq!(skip.divergence, ExploreDivergenceArg::SkipAndContinue);
        assert_eq!(
            skip.divergence.to_divergence_policy(),
            explore::ExploreDivergence::SkipAndContinue
        );
    }

    #[test]
    fn divergence_flag_rejects_unknown_value() {
        let err = Cli::try_parse_from([
            "pgsim",
            "explore",
            "--upstream",
            UPSTREAM,
            "--divergence",
            "ignore",
            "--",
            "true",
        ])
        .unwrap_err()
        .to_string()
        .to_ascii_lowercase();

        assert!(
            err.contains("divergence") && err.contains("ignore"),
            "unexpected parse error:\n{err}"
        );
    }
}
