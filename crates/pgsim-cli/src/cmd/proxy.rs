//! `pgsim proxy` subcommand launching the deterministic proxy and Control RPC sidecar.

use std::{borrow::Cow, process::ExitCode, str::FromStr};

use clap::Args;
use pgsim::core::{
    fault,
    policy::{self, pct},
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, server};

/// CLI representation of a single `--fault <worker:site:kind>` argument.
///
/// Accepts both bare numeric worker IDs (`1:0:disconnect`) and canonical `w`-prefixed IDs
/// (`w1:0:disconnect`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FaultSpecArg(pub(crate) fault::ScheduledFault);

impl FromStr for FaultSpecArg {
    type Err = error::CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let normalized = if raw.starts_with(|c: char| c.is_ascii_digit()) {
            Cow::Owned(format!("w{raw}"))
        } else {
            Cow::Borrowed(raw)
        };

        fault::ScheduledFault::from_str(&normalized)
            .map(Self)
            .map_err(|err| error::CliError::InvalidFaultSpec {
                raw: raw.to_owned(),
                reason: err.to_string(),
            })
    }
}

/// Arguments for `pgsim proxy`.
#[derive(Debug, Args)]
pub(crate) struct ProxyCmd {
    /// Shared listener, upstream, fault policy, trace output, and JSON flags.
    #[command(flatten)]
    pub(crate) server: args::ServerListenArgs,
    /// Shared PCT scheduling parameters (`--seed`, `--max-preemptions`, `--yield-budget`).
    #[command(flatten)]
    pub(crate) pct: args::PctArgs,
    /// Optional repeatable fault schedule in `<worker:site:kind>` format.
    #[arg(long = "fault")]
    pub(crate) faults: Vec<FaultSpecArg>,
}

impl ProxyCmd {
    /// Executes the proxy and Control RPC server until `SIGINT`/`SIGTERM` or RPC `Shutdown`.
    pub(crate) async fn run(self) -> Result<ExitCode, error::CliError> {
        let _ = self.server.json;
        let pct_args = self.pct.resolve();
        let sched_policy = pct::Pct::new(pct_args.config);
        let fault_policy = self.server.fault_policy.to_fault_policy();
        let scheduled = self.faults.into_iter().map(|spec| spec.0).collect();
        let fault_plan = fault::FaultPlan::new(scheduled, fault_policy);

        let run_cfg = server::ServerRunConfig {
            start: server::RuntimeStartSpec {
                listen: self.server.listen,
                rpc_listen: self.server.rpc_listen,
                upstream: self.server.upstream,
                seed: pct_args.seed,
                mode: policy::ExplorationMode::Pct,
                reset_sql: self.server.reset_sql,
                lock_observation: proxy_config::LockObservationMode::WaitOnly,
            },
            trace_out: self.server.trace_out,
        };

        run_cfg.run_with_policy(sched_policy, fault_plan).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_valid_fault_specs() {
        let cases = [
            ("1:0:ambiguous_commit", fault::FaultKind::AmbiguousCommit),
            (
                "w2:3:serialization_failure",
                fault::FaultKind::SerializationFailure,
            ),
            ("0:1:deadlock_detected", fault::FaultKind::DeadlockDetected),
            ("4:2:lock_not_available", fault::FaultKind::LockNotAvailable),
            ("5:0:statement_timeout", fault::FaultKind::StatementTimeout),
            (
                "6:1:read_only_transaction",
                fault::FaultKind::ReadOnlyTransaction,
            ),
            ("9:5:disconnect", fault::FaultKind::Disconnect),
        ];

        for (raw, expected_kind) in cases {
            let parsed = FaultSpecArg::from_str(raw).unwrap().0;
            assert_eq!(parsed.kind, expected_kind);
        }
    }

    #[test]
    fn rejects_malformed_fault_specs() {
        assert!(FaultSpecArg::from_str("1:0").is_err());
        assert!(FaultSpecArg::from_str("1:0:disconnect:extra").is_err());
        assert!(FaultSpecArg::from_str("abc:0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("1:xyz:disconnect").is_err());
        assert!(FaultSpecArg::from_str("1:0:bogus").is_err());
        assert!(FaultSpecArg::from_str("+1:0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("w+1:0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("1:+0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("w:0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("W1:0:disconnect").is_err());
        assert!(FaultSpecArg::from_str(":0:disconnect").is_err());
        assert!(FaultSpecArg::from_str("1::disconnect").is_err());
    }
}
