//! `pgsim proxy` subcommand launching the deterministic proxy and Control RPC sidecar.

use std::process::ExitCode;

use clap::Args;
use pgsim::core::{
    fault,
    policy::{self, pct},
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, server};

/// Arguments for `pgsim proxy`.
#[derive(Debug, Args)]
#[command(after_help = "\
Example:
  pgsim proxy --listen 127.0.0.1:0 --rpc-listen 127.0.0.1:0 --seed 42 \\
    --fault 1:0:ambiguous_commit --trace-out run.trace

Emits NDJSON `{\"event\":\"ready\",...}` on stdout and waits for clients to connect and send
Control RPC `shutdown` (or SIGINT/SIGTERM). Defaults to 127.0.0.1:6432 and 127.0.0.1:6433.")]
pub(crate) struct ProxyCmd {
    /// Shared listener, upstream, fault policy, and trace output flags.
    #[command(flatten)]
    pub(crate) server: args::ServerListenArgs,
    /// Shared PCT scheduling parameters (`--seed`, `--max-preemptions`, `--yield-budget`).
    #[command(flatten)]
    pub(crate) pct: args::PctArgs,
    /// Optional repeatable fault schedule in `<worker:site:kind>` format.
    ///
    /// `<worker>` accepts `1` or `w1`; `<site>` is a 0-based per-worker site index; `<kind>` is
    /// one of `ambiguous_commit`, `serialization_failure`, `deadlock_detected`,
    /// `lock_not_available`, `statement_timeout`, `read_only_transaction`, or `disconnect`.
    #[arg(long = "fault")]
    pub(crate) faults: Vec<args::FaultSpecArg>,
}

impl ProxyCmd {
    /// Executes the proxy and Control RPC server until `SIGINT`/`SIGTERM` or RPC `Shutdown`.
    pub(crate) async fn run(self) -> Result<ExitCode, error::CliError> {
        let pct_args = self.pct.resolve();
        let sched_policy = pct::Pct::new(pct_args.config);
        let fault_policy = self.server.fault_policy.to_fault_policy();
        let scheduled = self.faults.into_iter().map(|spec| spec.0).collect();
        let fault_plan = fault::FaultPlan::new(scheduled, fault_policy);
        let clock = self.server.proxy.clock.resolve()?;
        let tls = self.server.proxy.tls_resolved()?;
        let external_faults =
            args::resolve_external_fault_plan(&self.server.proxy.external_faults, None)?;

        let run_cfg = server::ServerRunConfig {
            start: server::RuntimeStartSpec {
                listen: self.server.listen,
                rpc_listen: self.server.rpc_listen,
                upstream: self.server.proxy.target.upstream,
                seed: pct_args.seed,
                mode: policy::ExplorationMode::Pct,
                reset_sql: self.server.proxy.reset_sql,
                lock_observation: proxy_config::LockObservationMode::WaitOnly,
                attribution: self.server.proxy.attribution.to_attribution_mode(),
                clock,
                tls,
                external_faults,
            },
            setup_sql: self.server.proxy.setup_sql,
            trace_out: self.server.trace_out,
        };

        run_cfg
            .run_with_policy(sched_policy, fault_plan, None)
            .await
    }
}

#[cfg(test)]
mod tests {
    use std::str::FromStr;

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
            let parsed = args::FaultSpecArg::from_str(raw).unwrap().0;
            assert_eq!(parsed.kind, expected_kind);
        }
    }

    #[test]
    fn rejects_malformed_fault_specs() {
        assert!(args::FaultSpecArg::from_str("1:0").is_err());
        assert!(args::FaultSpecArg::from_str("1:0:disconnect:extra").is_err());
        assert!(args::FaultSpecArg::from_str("abc:0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("1:xyz:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("1:0:bogus").is_err());
        assert!(args::FaultSpecArg::from_str("+1:0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("w+1:0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("1:+0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("w:0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("W1:0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str(":0:disconnect").is_err());
        assert!(args::FaultSpecArg::from_str("1::disconnect").is_err());
    }
}
