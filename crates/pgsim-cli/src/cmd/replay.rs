//! `pgsim replay` subcommand replaying a validated `.trace` v1 schedule and fault plan.

use std::{path::PathBuf, process::ExitCode};

use clap::{Args, ValueEnum};
use pgsim::core::{
    choice,
    policy::{self, pct, scripted},
    trace,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, server, trace_io};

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
Note: `replay` starts a proxy/RPC server (it does not accept `-- <cmd>`). It emits NDJSON
`{\"event\":\"ready\",...}` on stdout and blocks until a client/harness connects and sends
Control RPC `shutdown` (or SIGINT/SIGTERM). Defaults to 127.0.0.1:6432 and 127.0.0.1:6433.

Example:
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
}

impl ReplayCmd {
    /// Validates the input trace, builds the scripted policy and fault plan, and runs the server.
    pub(crate) async fn run(self) -> Result<ExitCode, error::CliError> {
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
}
