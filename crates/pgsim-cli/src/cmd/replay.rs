//! `pgsim replay` subcommand replaying a validated `.trace` v1 schedule and fault plan.

use std::{path::PathBuf, process::ExitCode, time::Instant};

use clap::{Args, ValueEnum};
use pgsim::{
    core::{
        choice, clock, effect, fault,
        policy::{self, pct, scripted},
        trace,
    },
    sweep,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, server, trace_io};

/// Selects the lock observation mode matching the recorded trace exploration mode.
pub(crate) const fn lock_observation_for_trace(
    recorded: &trace::Trace,
) -> proxy_config::LockObservationMode {
    if recorded.requires_relation_lock_observation() {
        proxy_config::LockObservationMode::WaitAndRelationLocks
    } else {
        proxy_config::LockObservationMode::WaitOnly
    }
}

/// Scheduling policy selected by [`DivergenceMode`].
enum ReplayPolicy {
    Strict(scripted::Scripted<scripted::StrictDivergence>),
    Fallback(Box<scripted::Scripted<pct::Pct>>),
}

/// Shared replay scheduling inputs constructed identically for sidecar and one-shot modes.
struct ReplayPlan {
    policy: ReplayPolicy,
    fault_plan: fault::FaultPlan,
    choice_oracle: Box<dyn choice::ChoiceOracle + Send>,
    lock_observation: proxy_config::LockObservationMode,
}

fn build_replay_plan(
    recorded: &trace::Trace,
    fault_policy: fault::FaultPolicy,
    divergence: DivergenceMode,
) -> ReplayPlan {
    let steps = recorded.to_scripted_steps();
    let decisions = recorded.to_choice_decisions();
    let fault_plan = recorded.to_fault_plan(fault_policy);
    let lock_observation = lock_observation_for_trace(recorded);

    let (policy, choice_oracle): (ReplayPolicy, Box<dyn choice::ChoiceOracle + Send>) =
        match divergence {
            DivergenceMode::Strict => (
                ReplayPolicy::Strict(scripted::Scripted::new(steps)),
                Box::new(choice::ScriptedChoices::new(decisions)),
            ),
            DivergenceMode::Fallback => {
                let fallback = pct::Pct::new(pct::PctConfig::new(recorded.seed()));
                (
                    ReplayPolicy::Fallback(Box::new(scripted::Scripted::with_fallback(
                        steps, fallback,
                    ))),
                    Box::new(choice::FallbackChoices::new(decisions, recorded.seed())),
                )
            }
        };

    ReplayPlan {
        policy,
        fault_plan,
        choice_oracle,
        lock_observation,
    }
}

/// Runs a single validated trace against an active external harness session without invoking
/// `HarnessSession::finish`.
///
/// Shared by one-shot `pgsim replay -- <cmd>` and `pgsim verify <TRACE_DIR> -- <cmd>`.
pub(crate) async fn run_trace_on_session(
    session: &harness::HarnessSession,
    recorded: &trace::Trace,
    fault_policy: fault::FaultPolicy,
    divergence: DivergenceMode,
    clock_policy: clock::ClockPolicy,
    external_faults: effect::ExternalFaultPlan,
) -> Result<harness::HarnessRunResult, error::CliError> {
    let workers = (!recorded.workers().is_empty()).then(|| recorded.workers().to_vec());
    let meta = harness::HarnessRunMeta {
        run_index: session.next_run_index(),
        phase: harness::HarnessPhase::Replay,
        workers,
    };
    let plan = build_replay_plan(recorded, fault_policy, divergence);

    match plan.policy {
        ReplayPolicy::Strict(policy) => {
            session
                .run_spec_raw(harness::HarnessRunSpec {
                    meta,
                    seed: recorded.seed(),
                    mode: policy::ExplorationMode::Scripted,
                    policy,
                    fault_injector: plan.fault_plan,
                    choice_oracle: Some(plan.choice_oracle),
                    lock_observation: plan.lock_observation,
                    clock: clock_policy,
                    external_faults,
                })
                .await
        }
        ReplayPolicy::Fallback(policy) => {
            session
                .run_spec_raw(harness::HarnessRunSpec {
                    meta,
                    seed: recorded.seed(),
                    mode: policy::ExplorationMode::Scripted,
                    policy: *policy,
                    fault_injector: plan.fault_plan,
                    choice_oracle: Some(plan.choice_oracle),
                    lock_observation: plan.lock_observation,
                    clock: clock_policy,
                    external_faults,
                })
                .await
        }
    }
}

/// Behavior when a live run diverges from the recorded `.trace` v1 step or choice sequence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum DivergenceMode {
    /// Fail immediately on any step mismatch, choice mismatch, or script exhaustion.
    Strict,
    /// Delegate mismatches and post-script steps/choices to `Pct` / `SeededChoices` seeded from
    /// the trace.
    Fallback,
}

/// Parsed execution mode for `pgsim replay`.
#[derive(Debug)]
pub(crate) enum ReplayMode {
    /// Streaming NDJSON sidecar server waiting for Control RPC `shutdown` or signal.
    Sidecar,
    /// One-shot execution spawning the validated external harness command once.
    OneShot(harness::HarnessCommand),
}

/// Raw clap arguments for `pgsim replay`, converted into [`ParsedReplayCmd`] before execution.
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
    /// Parses the raw clap arguments into a validated [`ParsedReplayCmd`] carrying an explicit
    /// [`ReplayMode`].
    pub(crate) fn into_parsed(self) -> Result<ParsedReplayCmd, error::CliError> {
        let mode = if self.explicit_command || !self.command.is_empty() {
            ReplayMode::OneShot(harness::HarnessCommand::try_from(self.command)?)
        } else {
            ReplayMode::Sidecar
        };

        Ok(ParsedReplayCmd {
            trace_path: self.trace_path,
            server: self.server,
            divergence: self.divergence,
            mode,
        })
    }
}

/// Validated `pgsim replay` command carrying its parsed [`ReplayMode`].
#[derive(Debug)]
pub(crate) struct ParsedReplayCmd {
    pub(crate) trace_path: PathBuf,
    pub(crate) server: args::ServerListenArgs,
    pub(crate) divergence: DivergenceMode,
    pub(crate) mode: ReplayMode,
}

impl ParsedReplayCmd {
    /// Returns `true` when running in streaming NDJSON sidecar mode.
    #[cfg(test)]
    pub(crate) const fn is_streaming(&self) -> bool {
        matches!(self.mode, ReplayMode::Sidecar)
    }

    /// Validates the input trace, builds the scripted policy and fault plan, and runs either
    /// one-shot harness mode or streaming sidecar mode.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        match self.mode {
            ReplayMode::Sidecar => {
                Self::run_sidecar(self.trace_path, self.server, self.divergence).await
            }
            ReplayMode::OneShot(command) => {
                Self::run_oneshot(
                    self.trace_path,
                    self.server,
                    self.divergence,
                    command,
                    formatting,
                )
                .await
            }
        }
    }

    async fn run_sidecar(
        trace_path: PathBuf,
        server: args::ServerListenArgs,
        divergence: DivergenceMode,
    ) -> Result<ExitCode, error::CliError> {
        let recorded = trace_io::read_and_parse(&trace_path)?;
        let fault_policy = server.fault_policy.to_fault_policy();
        let clock = server.proxy.clock.resolve_or_inherit(recorded.clock())?;
        let tls = server.proxy.tls_resolved()?;
        let external_faults =
            args::resolve_external_fault_plan(&server.proxy.external_faults, Some(&recorded))?;
        let plan = build_replay_plan(&recorded, fault_policy, divergence);
        let run_cfg = server::ServerRunConfig {
            start: server::RuntimeStartSpec {
                listen: server.listen,
                rpc_listen: server.rpc_listen,
                upstream: server.proxy.target.upstream,
                seed: recorded.seed(),
                mode: policy::ExplorationMode::Scripted,
                reset_sql: server.proxy.reset_sql,
                lock_observation: plan.lock_observation,
                attribution: server.proxy.attribution.to_attribution_mode(),
                clock,
                tls,
                external_faults,
            },
            setup_sql: server.proxy.setup_sql,
            trace_out: server.trace_out,
        };

        match plan.policy {
            ReplayPolicy::Strict(policy) => {
                run_cfg
                    .run_with_policy(policy, plan.fault_plan, Some(plan.choice_oracle))
                    .await
            }
            ReplayPolicy::Fallback(policy) => {
                run_cfg
                    .run_with_policy(*policy, plan.fault_plan, Some(plan.choice_oracle))
                    .await
            }
        }
    }

    async fn run_oneshot(
        trace_path: PathBuf,
        server: args::ServerListenArgs,
        divergence: DivergenceMode,
        command: harness::HarnessCommand,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let recorded = trace_io::read_and_parse(&trace_path)?;
        let fault_policy = server.fault_policy.to_fault_policy();
        let clock = server.proxy.clock.resolve_or_inherit(recorded.clock())?;
        let tls = server.proxy.tls_resolved()?;
        let external_faults =
            args::resolve_external_fault_plan(&server.proxy.external_faults, Some(&recorded))?;
        let upstream = server.proxy.target.upstream.clone();
        let ext_harness = harness::ExternalHarness::new(command, server.proxy.target.upstream)
            .with_reset_sql(server.proxy.reset_sql)
            .with_attribution(server.proxy.attribution.to_attribution_mode())
            .with_tls(tls);

        ext_harness
            .run_setup_sql(server.proxy.setup_sql.as_deref())
            .await?;

        let session = harness::HarnessSession::new(ext_harness);
        let run_result = run_trace_on_session(
            &session,
            &recorded,
            fault_policy,
            divergence,
            clock,
            external_faults,
        )
        .await;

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
                    summary: output::RunSummaryJson::into_from_broker(run.sim.broker),
                };
                let envelope = output::CommandEnvelope::new("replay", "passed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            sweep::InvariantStatus::Violated(reason) => {
                let written = trace_io::write_optional_atomic(
                    server.trace_out.as_deref(),
                    &run.sim.broker.trace,
                )?;
                let saved_trace = output::SavedTraceJson::from_optional(written, &upstream);
                let data = output::ReplayFailedData {
                    summary: output::RunSummaryJson::into_from_broker(run.sim.broker),
                    failure: output::FailureTailJson {
                        reason,
                        harness: snapshot.to_diagnostics(),
                        saved_trace,
                    },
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
    use super::*;
    use crate::{Command, try_parse_cli_from};

    const UPSTREAM: &str = "postgres://postgres@127.0.0.1:1/postgres";

    #[test]
    fn replay_distinguishes_omitted_and_explicit_separator() {
        let sidecar =
            try_parse_cli_from(["pgsim", "replay", "in.trace", "--upstream", UPSTREAM]).unwrap();
        match sidecar.command {
            Command::Replay(cmd) => {
                let parsed = cmd.into_parsed().unwrap();
                assert!(parsed.is_streaming());
                assert!(matches!(parsed.mode, ReplayMode::Sidecar));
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
        match sidecar_with_dashdash_value.command {
            Command::Replay(cmd) => {
                let parsed = cmd.into_parsed().unwrap();
                assert!(parsed.is_streaming());
                assert!(matches!(parsed.mode, ReplayMode::Sidecar));
                assert_eq!(parsed.server.proxy.reset_sql.as_deref(), Some("--"));
            }
            other => panic!("expected Replay command, got {other:?}"),
        }

        let empty_sep =
            try_parse_cli_from(["pgsim", "replay", "in.trace", "--upstream", UPSTREAM, "--"])
                .unwrap();
        match empty_sep.command {
            Command::Replay(cmd) => {
                assert!(matches!(
                    cmd.into_parsed(),
                    Err(error::CliError::EmptyCommand)
                ));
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
        match with_cmd.command {
            Command::Replay(cmd) => {
                let parsed = cmd.into_parsed().unwrap();
                assert!(!parsed.is_streaming());
                assert!(matches!(parsed.mode, ReplayMode::OneShot(ref c) if c.program() == "true"));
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
