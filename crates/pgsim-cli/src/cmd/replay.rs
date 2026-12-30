//! `pgsim replay` subcommand replaying a validated `.trace` v1 schedule and fault plan.

use std::{path::PathBuf, process::ExitCode};

use clap::{Args, ValueEnum};
use pgsim::core::{
    choice, error as core_error, ids,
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

/// Choice oracle that replays recorded decisions strictly until the first
/// [`core_error::CoreError::ChoiceDiverged`] (including script exhaustion) and then drops the
/// scripted oracle and delegates that draw and all subsequent draws to [`choice::SeededChoices`].
enum FallbackChoices {
    Replaying {
        scripted: choice::ScriptedChoices,
        fallback: choice::SeededChoices,
    },
    FallenBack(choice::SeededChoices),
}

impl FallbackChoices {
    fn new(decisions: Vec<choice::ChoiceDecision>, seed: ids::Seed) -> Self {
        Self::Replaying {
            scripted: choice::ScriptedChoices::new(decisions),
            fallback: choice::SeededChoices::new(seed),
        }
    }
}

impl choice::ChoiceOracle for FallbackChoices {
    fn choose(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
    ) -> Result<choice::ChoiceValue, core_error::CoreError> {
        match self {
            Self::FallenBack(fallback) => fallback.choose(worker, domain),
            Self::Replaying { scripted, fallback } => match scripted.choose(worker, domain) {
                Ok(value) => Ok(value),
                Err(core_error::CoreError::ChoiceDiverged { .. }) => {
                    let mut seed_oracle =
                        std::mem::replace(fallback, choice::SeededChoices::new(ids::Seed(0)));
                    let choice = seed_oracle.choose(worker, domain);
                    *self = Self::FallenBack(seed_oracle);

                    choice
                }
                Err(err) => Err(err),
            },
        }
    }
}

/// Arguments for `pgsim replay`.
#[derive(Debug, Args)]
pub(crate) struct ReplayCmd {
    /// Path to the `.trace` v1 JSON file to replay.
    pub(crate) trace_path: PathBuf,
    /// Shared listener, upstream, fault policy, trace output, and JSON flags.
    #[command(flatten)]
    pub(crate) server: args::ServerListenArgs,
    /// Divergence handling mode when scheduling steps or choices no longer match the trace.
    #[arg(long, value_enum, default_value_t = DivergenceMode::Strict)]
    pub(crate) divergence: DivergenceMode,
}

impl ReplayCmd {
    /// Validates the input trace, builds the scripted policy and fault plan, and runs the server.
    pub(crate) async fn run(self) -> Result<ExitCode, error::CliError> {
        let _ = self.server.json;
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
                let choice_oracle =
                    Some(Box::new(FallbackChoices::new(decisions, recorded.seed()))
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
