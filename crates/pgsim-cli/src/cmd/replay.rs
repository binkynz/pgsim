//! `pgsim replay` subcommand replaying a validated `.trace` v1 schedule and fault plan.

use std::{path::PathBuf, process::ExitCode, time::Instant};

use clap::{Args, ValueEnum};
use pgsim::{
    core::{
        choice,
        policy::{self, pct, scripted},
        trace,
    },
    sweep,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, server, trace_io};

/// Behavior when a live run diverges from the recorded `.trace` v1 step or choice sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum DivergenceMode {
    /// Fail immediately on any step mismatch, choice mismatch, or script exhaustion.
    Strict,
    /// Delegate mismatches and post-script steps/choices to `Pct` / `SeededChoices` seeded from
    /// the trace.
    Fallback,
}

/// Arguments for `pgsim replay`.
#[derive(Debug, Args)]
#[command(after_help = "\
One-shot mode (with `-- <cmd>`):
  Spawns the harness once against an ephemeral proxy/RPC listener (127.0.0.1:0) with
  `PGSIM_PHASE=replay` and `PGSIM_WORKERS` set from the recorded trace. Rejects explicit
  `--listen` and `--rpc-listen`. Emits a single `command: \"replay\"` JSON envelope (`passed`
  exit 0, `failed` exit 1, divergence/error exit 3). Writes `--trace-out` only when the replayed
  run fails (`outcome: \"failed\"`).

Sidecar mode (without `-- <cmd>`):
  Emits NDJSON `{\"event\":\"ready\",...}` on stdout and blocks until a client/harness connects
  and sends Control RPC `shutdown` (or SIGINT/SIGTERM). Defaults to 127.0.0.1:6432 and
  127.0.0.1:6433. Writes `--trace-out` on completion.

Examples:
  pgsim replay min.trace --reset-sql \"TRUNCATE accounts;\" -- ./harness
  pgsim replay min.trace --listen 127.0.0.1:0 --rpc-listen 127.0.0.1:0 --divergence strict")]
pub(crate) struct ReplayCmd {
    /// Path to the `.trace` v1 JSON file to replay.
    pub(crate) trace_path: PathBuf,
    /// Shared listener, upstream, fault policy, and trace output flags.
    #[command(flatten)]
    pub(crate) server: args::ServerListenArgs,
    /// Divergence handling mode when scheduling steps or choices no longer match the trace.
    #[arg(long, value_enum, default_value_t = DivergenceMode::Strict)]
    pub(crate) divergence: DivergenceMode,
    /// Optional external harness command executed once after `--` against an ephemeral proxy.
    ///
    /// When omitted, `replay` runs in streaming NDJSON sidecar mode until Control RPC `shutdown`
    /// or `SIGINT`/`SIGTERM`. Conflicts with explicit `--listen` and `--rpc-listen`.
    #[arg(last = true, conflicts_with_all = ["listen", "rpc_listen"])]
    pub(crate) command: Vec<String>,
    /// Tracks whether `--` was explicitly passed on the command line (even with no trailing args).
    #[arg(skip)]
    pub(crate) explicit_command: bool,
}

impl ReplayCmd {
    /// Returns `true` when `replay` was invoked in one-shot mode (with `--`), even if the
    /// command vector is empty.
    pub(crate) fn is_oneshot(&self) -> bool {
        self.explicit_command || !self.command.is_empty()
    }

    /// Validates the input trace, builds the scripted policy and fault plan, and runs either
    /// one-shot harness mode (when `-- <cmd>` is present) or streaming sidecar mode.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        if self.is_oneshot() {
            self.run_oneshot(formatting).await
        } else {
            self.run_sidecar().await
        }
    }

    async fn run_sidecar(self) -> Result<ExitCode, error::CliError> {
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw)?;
        let steps = recorded.to_scripted_steps();
        let decisions = recorded.to_choice_decisions();
        let fault_policy = self.server.fault_policy.to_fault_policy();
        let fault_plan = recorded.to_fault_plan(fault_policy);

        let run_cfg = server::ServerRunConfig {
            start: server::RuntimeStartSpec {
                listen: self.server.listen,
                rpc_listen: self.server.rpc_listen,
                upstream: self.server.upstream,
                seed: recorded.seed(),
                mode: policy::ExplorationMode::Scripted,
                reset_sql: self.server.reset_sql,
                lock_observation: proxy_config::LockObservationMode::WaitOnly,
            },
            setup_sql: self.server.setup_sql,
            trace_out: self.server.trace_out,
        };

        match self.divergence {
            DivergenceMode::Strict => {
                let choice_oracle = Some(Box::new(choice::ScriptedChoices::new(decisions))
                    as Box<dyn choice::ChoiceOracle + Send>);
                let sched = scripted::Scripted::new(steps);
                run_cfg
                    .run_with_policy(sched, fault_plan, choice_oracle)
                    .await
            }
            DivergenceMode::Fallback => {
                let choice_oracle = Some(Box::new(choice::FallbackChoices::new(
                    decisions,
                    recorded.seed(),
                ))
                    as Box<dyn choice::ChoiceOracle + Send>);
                let fallback = pct::Pct::new(pct::PctConfig::new(recorded.seed()));
                let sched = scripted::Scripted::with_fallback(steps, fallback);
                run_cfg
                    .run_with_policy(sched, fault_plan, choice_oracle)
                    .await
            }
        }
    }

    async fn run_oneshot(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let command = harness::HarnessCommand::try_from(self.command)?;
        let raw = trace_io::read(&self.trace_path)?;
        let recorded = trace::Trace::from_json(&raw)?;
        let upstream = self.server.upstream.clone();
        let ext_harness = harness::ExternalHarness::new(command, self.server.upstream)
            .with_reset_sql(self.server.reset_sql);

        ext_harness
            .run_setup_sql(self.server.setup_sql.as_deref())
            .await?;

        let session = harness::HarnessSession::new(ext_harness);
        let steps = recorded.to_scripted_steps();
        let decisions = recorded.to_choice_decisions();
        let fault_policy = self.server.fault_policy.to_fault_policy();
        let fault_plan = recorded.to_fault_plan(fault_policy);
        let workers = (!recorded.workers().is_empty()).then(|| recorded.workers().to_vec());
        let meta = harness::HarnessRunMeta {
            run_index: session.next_run_index(),
            phase: harness::HarnessPhase::Replay,
            workers,
        };

        let run_result = match self.divergence {
            DivergenceMode::Strict => {
                let spec = harness::HarnessRunSpec {
                    meta,
                    seed: recorded.seed(),
                    mode: policy::ExplorationMode::Scripted,
                    policy: scripted::Scripted::new(steps),
                    fault_injector: fault_plan,
                    choice_oracle: Some(Box::new(choice::ScriptedChoices::new(decisions))
                        as Box<dyn choice::ChoiceOracle + Send>),
                    lock_observation: proxy_config::LockObservationMode::WaitOnly,
                };
                session.run_spec_raw(spec).await
            }
            DivergenceMode::Fallback => {
                let fallback = pct::Pct::new(pct::PctConfig::new(recorded.seed()));
                let spec = harness::HarnessRunSpec {
                    meta,
                    seed: recorded.seed(),
                    mode: policy::ExplorationMode::Scripted,
                    policy: scripted::Scripted::with_fallback(steps, fallback),
                    fault_injector: fault_plan,
                    choice_oracle: Some(Box::new(choice::FallbackChoices::new(
                        decisions,
                        recorded.seed(),
                    ))
                        as Box<dyn choice::ChoiceOracle + Send>),
                    lock_observation: proxy_config::LockObservationMode::WaitOnly,
                };
                session.run_spec_raw(spec).await
            }
        };

        let run = session.finish(run_result)?;
        let snapshot = harness::LastChildSnapshot {
            status: run.status,
            stdout_tail: run.stdout_tail,
            stderr_tail: run.stderr_tail,
        };
        let elapsed = started.elapsed();

        match harness::evaluate_child_status(Some(&snapshot)) {
            sweep::InvariantStatus::Held => {
                let data = output::ReplayPassedData {
                    observed_site_count: run.sim.broker.observed_sites.len(),
                    faults_fired: run.sim.broker.faults_fired,
                    deadlocks: run.sim.broker.deadlocks,
                    choices: run.sim.broker.choices,
                    coverage_features: run.sim.broker.coverage.len(),
                };
                let envelope = output::CommandEnvelope::new("replay", "passed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            sweep::InvariantStatus::Violated(reason) => {
                let written = trace_io::write_optional_atomic(
                    self.server.trace_out.as_deref(),
                    &run.sim.broker.trace,
                )?;
                let saved = output::SavedTraceJson::from_optional(written, &upstream);
                let (trace_out, next_commands) = output::SavedTraceJson::into_parts(saved);
                let data = output::ReplayFailedData {
                    reason,
                    observed_site_count: run.sim.broker.observed_sites.len(),
                    faults_fired: run.sim.broker.faults_fired,
                    deadlocks: run.sim.broker.deadlocks,
                    choices: run.sim.broker.choices,
                    coverage_features: run.sim.broker.coverage.len(),
                    harness: snapshot.to_diagnostics(),
                    trace_out,
                    next_commands,
                };
                let envelope = output::CommandEnvelope::new("replay", "failed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
            _ => Err(error::CliError::UnexpectedOutcome { command: "replay" }),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{Command, try_parse_cli_from};

    const UPSTREAM: &str = "postgres://postgres@127.0.0.1:1/postgres";

    #[test]
    fn replay_distinguishes_omitted_and_explicit_separator() {
        let sidecar =
            try_parse_cli_from(["pgsim", "replay", "in.trace", "--upstream", UPSTREAM]).unwrap();
        assert!(sidecar.command.is_streaming());
        match sidecar.command {
            Command::Replay(cmd) => {
                assert!(!cmd.explicit_command);
                assert!(!cmd.is_oneshot());
            }
            other => panic!("expected Replay command, got {other:?}"),
        }

        let sidecar_with_dashdash_value = try_parse_cli_from([
            "pgsim",
            "replay",
            "in.trace",
            "--upstream",
            UPSTREAM,
            "--reset-sql=--",
        ])
        .unwrap();
        assert!(sidecar_with_dashdash_value.command.is_streaming());
        match sidecar_with_dashdash_value.command {
            Command::Replay(cmd) => {
                assert!(!cmd.explicit_command);
                assert!(!cmd.is_oneshot());
                assert_eq!(cmd.server.reset_sql.as_deref(), Some("--"));
            }
            other => panic!("expected Replay command, got {other:?}"),
        }

        let empty_sep =
            try_parse_cli_from(["pgsim", "replay", "in.trace", "--upstream", UPSTREAM, "--"])
                .unwrap();
        assert!(!empty_sep.command.is_streaming());
        match empty_sep.command {
            Command::Replay(cmd) => {
                assert!(cmd.explicit_command);
                assert!(cmd.is_oneshot());
                assert!(cmd.command.is_empty());
            }
            other => panic!("expected Replay command, got {other:?}"),
        }

        let with_cmd = try_parse_cli_from([
            "pgsim",
            "replay",
            "in.trace",
            "--upstream",
            UPSTREAM,
            "--",
            "true",
        ])
        .unwrap();
        assert!(!with_cmd.command.is_streaming());
        match with_cmd.command {
            Command::Replay(cmd) => {
                assert!(cmd.explicit_command);
                assert!(cmd.is_oneshot());
                assert_eq!(cmd.command, vec!["true"]);
            }
            other => panic!("expected Replay command, got {other:?}"),
        }
    }

    #[test]
    fn replay_rejects_listen_and_rpc_listen_in_oneshot_mode() {
        for flag in ["--listen", "--rpc-listen"] {
            let err = try_parse_cli_from([
                "pgsim",
                "replay",
                "in.trace",
                "--upstream",
                UPSTREAM,
                flag,
                "127.0.0.1:7000",
                "--",
                "true",
            ])
            .unwrap_err();
            assert_eq!(err.kind(), clap::error::ErrorKind::ArgumentConflict);

            let empty_sep_err = try_parse_cli_from([
                "pgsim",
                "replay",
                "in.trace",
                "--upstream",
                UPSTREAM,
                flag,
                "127.0.0.1:7000",
                "--",
            ])
            .unwrap_err();
            assert_eq!(
                empty_sep_err.kind(),
                clap::error::ErrorKind::ArgumentConflict
            );
        }
    }
}
