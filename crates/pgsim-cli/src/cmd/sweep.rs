//! `pgsim sweep` subcommand running baseline + exhaustive single-fault sweeps via an external
//! harness command.

use std::{path::Path, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{fault, policy, policy::pct, trace},
    sweep,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output, trace_io};

/// Arguments for `pgsim sweep`.
#[derive(Debug, Args)]
pub(crate) struct SweepCmd {
    /// Shared PCT scheduling parameters (`--seed`, `--max-preemptions`, `--yield-budget`).
    #[command(flatten)]
    pub(crate) pct: args::PctArgs,
    /// Repeatable fault classes to inject (defaults to all built-in fault kinds).
    #[arg(long = "fault-kind", value_enum)]
    pub(crate) fault_kinds: Vec<args::FaultKindArg>,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = args::FaultPolicyArg::Strict)]
    pub(crate) fault_policy: args::FaultPolicyArg,
    /// Maximum number of single-fault runs executed after filtering and expansion.
    #[arg(long)]
    pub(crate) max_faults: Option<usize>,
    /// Repeatable worker ID filter accepting `1` or `w1` (defaults to all workers).
    #[arg(long = "worker")]
    pub(crate) workers: Vec<args::WorkerIdArg>,
    /// Repeatable wire boundary site-kind filter (defaults to all site kinds).
    #[arg(long = "site-kind", value_enum)]
    pub(crate) site_kinds: Vec<args::SiteKindArg>,
    /// Repeatable hexadecimal SQL fingerprint filter (accepts optional `0x` prefix).
    #[arg(long = "fingerprint")]
    pub(crate) fingerprints: Vec<trace::SqlFingerprint>,
    /// Downsampling strategy applied when `--max-faults` trims the expanded fault list.
    #[arg(long, value_enum, default_value_t = args::SamplingStrategyArg::Uniform)]
    pub(crate) sampling: args::SamplingStrategyArg,
    /// Include pure transaction-control executable queries (e.g., `BEGIN`, `COMMIT`) in the sweep.
    #[arg(long)]
    pub(crate) include_tx_control: bool,
    /// Shared external harness flags (`--upstream`, `--reset-sql`, `--trace-out`, `--json`, `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

impl SweepCmd {
    /// Runs the baseline followed by each valid single-fault plan and stops at the first failure.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let _ = self.harness.json;
        let started = Instant::now();
        let (command, upstream_ep, reset_sql, trace_out) = self.harness.parse_command()?;
        let upstream = upstream_ep.clone();
        let pct_args = self.pct.resolve();
        let fault_policy = self.fault_policy.to_fault_policy();
        let fault_kinds = args::FaultKindArg::resolve_all(self.fault_kinds);
        let mut filter = fault::SweepFilter::new()
            .with_workers(self.workers.into_iter().map(|w| w.0))
            .with_site_kinds(
                self.site_kinds
                    .into_iter()
                    .map(args::SiteKindArg::to_site_kind),
            )
            .with_sql_fingerprints(self.fingerprints)
            .with_max_faults(self.max_faults)
            .with_sampling(self.sampling.to_sampling_strategy());
        if self.include_tx_control {
            filter = filter.include_tx_control();
        }
        let ext_harness =
            harness::ExternalHarness::new(command, upstream_ep).with_reset_sql(reset_sql);
        let session = harness::HarnessSession::new(ext_harness);
        let runner = sweep::SweepRunner::new(fault_kinds, fault_policy).with_filter(filter);

        let result = runner
            .run_async(
                |maybe_plan| {
                    let run_index = session.next_run_index();
                    let phase = if maybe_plan.is_none() {
                        harness::HarnessPhase::Baseline
                    } else {
                        harness::HarnessPhase::Fault
                    };
                    let fault_plan = maybe_plan
                        .unwrap_or_else(|| fault::FaultPlan::new(Vec::new(), fault_policy));
                    let spec = harness::HarnessRunSpec {
                        meta: harness::HarnessRunMeta {
                            run_index,
                            phase,
                            workers: None,
                        },
                        seed: pct_args.seed,
                        mode: policy::ExplorationMode::ExhaustiveFaults,
                        policy: pct::Pct::new(pct_args.config),
                        fault_injector: fault_plan,
                        choice_oracle: None,
                        lock_observation: proxy_config::LockObservationMode::WaitOnly,
                    };
                    let session = &session;

                    async move { session.run_spec(spec).await }
                },
                |_outcome| {
                    let status = session.evaluate_last_child();

                    async move { status }
                },
            )
            .await;

        let sweep_outcome = session.finish(result)?;
        let failure_diag = session.take_failure_diagnostics();

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            trace_out.as_deref(),
            &upstream,
            &sweep_outcome,
            failure_diag,
        )
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        trace_out: Option<&Path>,
        upstream: &pgsim_proxy::config::UpstreamEndpoint,
        sweep_outcome: &sweep::SweepOutcome,
        harness: output::HarnessDiagnosticsJson,
    ) -> Result<ExitCode, error::CliError> {
        let (payload, exit_code) = match sweep_outcome {
            sweep::SweepOutcome::AllPassed {
                baseline,
                faults_tested,
            } => (
                output::SweepOutputJson::AllPassed {
                    faults_tested: *faults_tested,
                    observed_site_count: baseline.broker.observed_sites.len(),
                    faults_fired: baseline.broker.faults_fired.clone(),
                    deadlocks: baseline.broker.deadlocks.clone(),
                    coverage_features: baseline.broker.coverage.len(),
                },
                ExitCode::SUCCESS,
            ),
            sweep::SweepOutcome::BaselineFailed { outcome, reason } => {
                let saved_trace = output::SavedTraceJson::from_optional(
                    trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?,
                    upstream,
                );

                (
                    output::SweepOutputJson::BaselineFailed {
                        faults_tested: 0,
                        reason: reason.clone(),
                        observed_site_count: outcome.broker.observed_sites.len(),
                        faults_fired: outcome.broker.faults_fired.clone(),
                        deadlocks: outcome.broker.deadlocks.clone(),
                        coverage_features: outcome.broker.coverage.len(),
                        harness,
                        saved_trace,
                    },
                    ExitCode::from(error::EXIT_DOMAIN_FAILURE),
                )
            }
            sweep::SweepOutcome::FailureFound {
                fault,
                outcome,
                reason,
                faults_tested,
            } => {
                let saved_trace = output::SavedTraceJson::from_optional(
                    trace_io::write_optional_atomic(trace_out, &outcome.broker.trace)?,
                    upstream,
                );

                (
                    output::SweepOutputJson::FailureFound {
                        faults_tested: *faults_tested,
                        reason: reason.clone(),
                        fault: fault.clone(),
                        triggered_fault: Some(output::TriggeredFaultJson::from_scheduled(
                            fault,
                            &outcome.broker.observed_sites,
                        )),
                        observed_site_count: outcome.broker.observed_sites.len(),
                        faults_fired: outcome.broker.faults_fired.clone(),
                        deadlocks: outcome.broker.deadlocks.clone(),
                        coverage_features: outcome.broker.coverage.len(),
                        harness,
                        saved_trace,
                    },
                    ExitCode::from(error::EXIT_DOMAIN_FAILURE),
                )
            }
            _ => return Err(error::CliError::UnexpectedOutcome { command: "sweep" }),
        };

        let envelope =
            output::CommandEnvelope::new("sweep", payload.status_label(), elapsed, payload);

        formatting.write(&envelope)?;

        Ok(exit_code)
    }
}
