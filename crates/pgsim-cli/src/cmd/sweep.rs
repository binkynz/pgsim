//! `pgsim sweep` subcommand running baseline + exhaustive single-fault sweeps via an external
//! harness command.

use std::{num::NonZeroUsize, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{
    core::{clock, fault, policy, policy::pct, trace},
    sweep,
};
use pgsim_proxy::config as proxy_config;

use crate::{args, error, harness, output};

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
    /// Maximum number of single-fault runs executed after filtering and expansion (omitted runs
    /// exhaustively; `0` runs the clean baseline only).
    #[arg(long)]
    pub(crate) max_faults: Option<usize>,
    /// Repeatable worker ID filter accepting `1` or `w1` (defaults to all workers).
    #[arg(long = "worker")]
    pub(crate) workers: Vec<args::WorkerIdArg>,
    /// Repeatable wire boundary site-kind filter (defaults to all site kinds).
    #[arg(long = "site-kind", value_enum)]
    pub(crate) site_kinds: Vec<args::SiteKindArg>,
    /// Repeatable hexadecimal SQL fingerprint filter (accepts optional `0x` prefix; traces emit
    /// 16-char lowercase hex, inspect with `pgsim inspect`).
    #[arg(long = "fingerprint")]
    pub(crate) fingerprints: Vec<trace::SqlFingerprint>,
    /// Downsampling strategy applied when `--max-faults` trims the expanded fault list.
    #[arg(long, value_enum, default_value_t = args::SamplingStrategyArg::Uniform)]
    pub(crate) sampling: args::SamplingStrategyArg,
    /// Include pure transaction-control executable queries (e.g., `BEGIN`, `COMMIT`) in the sweep.
    #[arg(long)]
    pub(crate) include_tx_control: bool,
    /// Minimize the failing trace by dropping faults, preemptions, choices, and workers. Pass
    /// `--trace-out` to persist the minimized file (overwrites only when strictly smaller).
    #[arg(long)]
    pub(crate) auto_shrink: bool,
    /// Shared external harness flags (`--upstream`, `--setup-sql`, `--reset-sql`, `--trace-out`,
    /// `--`).
    #[command(flatten)]
    pub(crate) harness: args::ExternalHarnessArgs,
}

impl SweepCmd {
    /// Runs the baseline followed by each valid single-fault plan and stops at the first failure.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let parsed = self.harness.parse_command()?;
        let upstream = parsed.upstream.clone();
        let trace_out = parsed.trace_out;
        let pct_args = self.pct.resolve();
        let fault_policy = self.fault_policy.to_fault_policy();
        let fault_kinds = args::FaultKindArg::resolve_all(self.fault_kinds);
        let mut site = fault::SiteFilter::all()
            .workers(self.workers.into_iter().map(|w| w.0))
            .site_kinds(
                self.site_kinds
                    .into_iter()
                    .map(args::SiteKindArg::to_site_kind),
            )
            .fingerprints(self.fingerprints);
        if self.include_tx_control {
            site = site.include_tx_control();
        }
        let clock = parsed.clock.resolve()?;
        let tls = parsed.tls.resolve(&parsed.upstream)?;
        let ext_harness = harness::ExternalHarness::new(parsed.command, parsed.upstream)
            .with_reset_sql(parsed.reset_sql)
            .with_attribution(parsed.attribution)
            .with_clock(clock)
            .with_tls(tls);
        ext_harness
            .run_setup_sql(parsed.setup_sql.as_deref())
            .await?;
        let session = harness::HarnessSession::new(ext_harness);

        let result = if self.max_faults == Some(0) {
            Self::run_baseline_only(&session, &pct_args, fault_policy).await
        } else {
            let limit = match self.max_faults.and_then(NonZeroUsize::new) {
                Some(max_runs) => fault::SweepLimit::Sample {
                    max_runs,
                    strategy: self.sampling.to_sampling_strategy(),
                },
                None => fault::SweepLimit::Exhaustive,
            };
            let filter = fault::SweepFilter::new().with_site(site).with_limit(limit);
            let runner = sweep::SweepRunner::new(fault_kinds, fault_policy).with_filter(filter);

            runner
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
                        let spec = Self::run_spec(
                            run_index,
                            phase,
                            &pct_args,
                            fault_plan,
                            session.clock(),
                        );
                        let session = &session;

                        async move { session.run_spec(spec).await }
                    },
                    |_outcome| {
                        let status = session.evaluate_last_child();

                        async move { status }
                    },
                )
                .await
        };

        let sweep_outcome = session.finish(result)?;
        let failure_diag = session.take_failure_diagnostics();
        let failing_trace = match &sweep_outcome {
            sweep::SweepOutcome::BaselineFailed { outcome, .. }
            | sweep::SweepOutcome::FailureFound { outcome, .. } => Some(&outcome.broker.trace),
            _ => None,
        };
        let (shrunk, saved_trace) = match failing_trace {
            Some(recorded) => {
                let auto_shrink = self.auto_shrink.then_some(super::shrink::AutoShrinkConfig {
                    yield_budget: pct_args.config.yield_budget,
                    fault_policy,
                });
                super::shrink::finalize_failing_run(
                    &session,
                    recorded,
                    auto_shrink,
                    trace_out.as_deref(),
                    &upstream,
                )
                .await?
            }
            None => (None, None),
        };

        Self::finish_outcome(
            formatting,
            started.elapsed(),
            &sweep_outcome,
            failure_diag,
            shrunk,
            saved_trace,
        )
    }

    async fn run_baseline_only(
        session: &harness::HarnessSession,
        pct_args: &args::ResolvedPctArgs,
        fault_policy: fault::FaultPolicy,
    ) -> Result<sweep::SweepOutcome, error::CliError> {
        let run_index = session.next_run_index();
        let fault_plan = fault::FaultPlan::new(Vec::new(), fault_policy);
        let spec = Self::run_spec(
            run_index,
            harness::HarnessPhase::Baseline,
            pct_args,
            fault_plan,
            session.clock(),
        );
        let baseline = session.run_spec(spec).await?;

        if let sweep::InvariantStatus::Violated(reason) = session.evaluate_last_child() {
            return Ok(sweep::SweepOutcome::BaselineFailed {
                outcome: Box::new(baseline),
                reason,
                shrunk: None,
                trace_path: None,
            });
        }

        Ok(sweep::SweepOutcome::AllPassed {
            baseline: Box::new(baseline),
            faults_tested: 0,
        })
    }

    fn run_spec(
        run_index: usize,
        phase: harness::HarnessPhase,
        pct_args: &args::ResolvedPctArgs,
        fault_injector: fault::FaultPlan,
        clock: clock::ClockPolicy,
    ) -> harness::HarnessRunSpec<pct::Pct, fault::FaultPlan> {
        harness::HarnessRunSpec {
            meta: harness::HarnessRunMeta {
                run_index,
                phase,
                workers: None,
            },
            seed: pct_args.seed,
            mode: policy::ExplorationMode::ExhaustiveFaults,
            policy: pct::Pct::new(pct_args.config),
            fault_injector,
            choice_oracle: None,
            lock_observation: proxy_config::LockObservationMode::WaitOnly,
            clock,
        }
    }

    fn finish_outcome(
        formatting: output::JsonFormatting,
        elapsed: std::time::Duration,
        sweep_outcome: &sweep::SweepOutcome,
        harness: output::HarnessDiagnosticsJson,
        shrunk: Option<output::ShrunkSummaryJson>,
        saved_trace: Option<output::SavedTraceJson>,
    ) -> Result<ExitCode, error::CliError> {
        match sweep_outcome {
            sweep::SweepOutcome::AllPassed {
                baseline,
                faults_tested,
            } => {
                let data = output::SweepAllPassedData {
                    faults_tested: *faults_tested,
                    metrics: output::RunMetricsJson::from_broker(&baseline.broker),
                    faults_fired: baseline.broker.faults_fired.clone(),
                };
                let envelope = output::CommandEnvelope::new("sweep", "all_passed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::SUCCESS)
            }
            sweep::SweepOutcome::BaselineFailed {
                outcome, reason, ..
            } => {
                let data = output::SweepBaselineFailedData {
                    faults_tested: 0,
                    reason: reason.clone(),
                    metrics: output::RunMetricsJson::from_broker(&outcome.broker),
                    faults_fired: outcome.broker.faults_fired.clone(),
                    harness,
                    saved_trace,
                    shrunk,
                };
                let envelope =
                    output::CommandEnvelope::new("sweep", "baseline_failed", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
            sweep::SweepOutcome::FailureFound {
                fault,
                outcome,
                reason,
                faults_tested,
                ..
            } => {
                let data = output::SweepFailureFoundData {
                    faults_tested: *faults_tested,
                    reason: reason.clone(),
                    fault: fault.clone(),
                    triggered_fault: Some(output::TriggeredFaultJson::from_scheduled(
                        fault,
                        &outcome.broker.observed_sites,
                    )),
                    metrics: output::RunMetricsJson::from_broker(&outcome.broker),
                    faults_fired: outcome.broker.faults_fired.clone(),
                    harness,
                    saved_trace,
                    shrunk,
                };
                let envelope =
                    output::CommandEnvelope::new("sweep", "failure_found", elapsed, data);

                formatting.write(&envelope)?;

                Ok(ExitCode::from(error::EXIT_DOMAIN_FAILURE))
            }
            _ => Err(error::CliError::UnexpectedOutcome { command: "sweep" }),
        }
    }
}
