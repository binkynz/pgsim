//! `pgsim verify` subcommand replaying every `.trace` v1 file in a directory in sorted order.

use std::{path::PathBuf, process::ExitCode, time::Instant};

use clap::Args;
use pgsim::{error as sim_error, scenario, suite, sweep};
use pgsim_proxy::config as proxy_config;

use crate::{args, cmd::replay, error, harness, output};

/// Converts the CLI `--fail-fast` flag into the canonical SDK [`scenario::SuiteStopPolicy`].
const fn stop_policy_from_flag(fail_fast: bool) -> scenario::SuiteStopPolicy {
    if fail_fast {
        scenario::SuiteStopPolicy::FailFast
    } else {
        scenario::SuiteStopPolicy::RunAll
    }
}

/// Cohesive accumulator deriving all `pgsim verify` counts, outcome, and exit code strictly from
/// recorded per-trace results.
struct VerifyReport {
    results: Vec<output::VerifyTraceResultJson>,
}

impl VerifyReport {
    fn with_capacity(capacity: usize) -> Self {
        Self {
            results: Vec::with_capacity(capacity),
        }
    }

    fn push(&mut self, item: output::VerifyTraceResultJson) {
        self.results.push(item);
    }

    fn should_stop(&self, policy: scenario::SuiteStopPolicy) -> bool {
        policy == scenario::SuiteStopPolicy::FailFast
            && self
                .results
                .last()
                .is_some_and(|item| !matches!(item.outcome, output::VerifyTraceOutcomeJson::Passed))
    }

    fn finish(self) -> (output::VerifyDataJson, &'static str, ExitCode) {
        let mut passed_count = 0usize;
        let mut failed_count = 0usize;
        let mut has_runtime_or_divergence = false;

        for item in &self.results {
            match item.outcome {
                output::VerifyTraceOutcomeJson::Passed => {
                    passed_count = passed_count.saturating_add(1);
                }
                output::VerifyTraceOutcomeJson::Failed { .. } => {
                    failed_count = failed_count.saturating_add(1);
                }
                output::VerifyTraceOutcomeJson::Diverged { .. }
                | output::VerifyTraceOutcomeJson::Error { .. } => {
                    failed_count = failed_count.saturating_add(1);
                    has_runtime_or_divergence = true;
                }
            }
        }

        let traces_replayed = self.results.len();
        let all_passed = failed_count == 0;
        let outcome = if all_passed { "passed" } else { "failed" };
        let exit_code = if has_runtime_or_divergence {
            ExitCode::from(error::EXIT_RUNTIME_ERROR)
        } else if failed_count > 0 {
            ExitCode::from(error::EXIT_DOMAIN_FAILURE)
        } else {
            ExitCode::SUCCESS
        };
        let data = output::VerifyDataJson {
            traces_replayed,
            passed_count,
            failed_count,
            results: self.results,
        };

        (data, outcome, exit_code)
    }
}

/// Arguments for `pgsim verify`.
#[derive(Debug, Args)]
#[command(after_help = "\
Replays every regular `*.trace` v1 file in `<TRACE_DIR>` in deterministic filename order against
an external harness command (`-- <cmd>`). Runs `--setup-sql` once before iterating traces and
`--reset-sql` before each trace.

Exit codes:
  0    All traces passed
  1    One or more traces failed invariant (with no runtime or strict divergence errors)
  2    Usage error, missing/non-dir/empty `<TRACE_DIR>`, or malformed `.trace` input
  3    Runtime/infrastructure error or strict replay divergence

Example:
  pgsim verify ./traces --reset-sql \"TRUNCATE accounts;\" -- ./harness")]
pub(crate) struct VerifyCmd {
    /// Directory containing `.trace` v1 JSON files to replay deterministically.
    pub(crate) trace_dir: PathBuf,
    /// Upstream PostgreSQL connection URL (falls back to `DATABASE_URL`).
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Optional SQL executed once on the control connection before replaying any traces.
    #[arg(long)]
    pub(crate) setup_sql: Option<String>,
    /// Optional SQL executed on the control connection before each trace replay.
    #[arg(long)]
    pub(crate) reset_sql: Option<String>,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = args::FaultPolicyArg::Strict)]
    pub(crate) fault_policy: args::FaultPolicyArg,
    /// How `pgsim-proxy` attributes accepted client connections to logical workers.
    #[arg(long, value_enum, default_value_t = args::AttributionModeArg::Explicit)]
    pub(crate) attribution: args::AttributionModeArg,
    /// Virtual SQL clock flags (`--clock-initial-us`, `--clock-step-us`).
    #[command(flatten)]
    pub(crate) clock: args::ClockArgs,
    /// Upstream and client TLS flags.
    #[command(flatten)]
    pub(crate) tls: args::TlsArgs,
    /// Divergence handling mode when scheduling steps or choices no longer match a trace.
    #[arg(long, value_enum, default_value_t = replay::DivergenceMode::Strict)]
    pub(crate) divergence: replay::DivergenceMode,
    /// Stop after the first failing, diverged, or errored trace.
    #[arg(long)]
    pub(crate) fail_fast: bool,
    /// External harness command executed after `--` for each trace in `<TRACE_DIR>`.
    #[arg(last = true, required = true)]
    pub(crate) command: Vec<String>,
}

impl VerifyCmd {
    /// Validates `<TRACE_DIR>` into a sorted non-empty [`suite::TraceSuite`], executes optional
    /// one-time setup SQL, replays every trace, and emits a canonical v1 JSON envelope.
    pub(crate) async fn run(
        self,
        formatting: output::JsonFormatting,
    ) -> Result<ExitCode, error::CliError> {
        let started = Instant::now();
        let command = harness::HarnessCommand::try_from(self.command)?;
        let stop_policy = stop_policy_from_flag(self.fail_fast);
        let loaded_suite =
            suite::TraceSuite::load_dir(&self.trace_dir).map_err(sim_error::SimError::from)?;
        let resolved_clocks: Vec<_> = loaded_suite
            .iter()
            .map(|entry| self.clock.resolve_or_inherit(entry.trace().clock()))
            .collect::<Result<_, _>>()?;

        let tls = self.tls.resolve(&self.upstream)?;
        let ext_harness = harness::ExternalHarness::new(command, self.upstream)
            .with_reset_sql(self.reset_sql)
            .with_attribution(self.attribution.to_attribution_mode())
            .with_tls(tls);
        ext_harness.run_setup_sql(self.setup_sql.as_deref()).await?;

        let session = harness::HarnessSession::new(ext_harness);
        let fault_policy = self.fault_policy.to_fault_policy();
        let mut report = VerifyReport::with_capacity(loaded_suite.len().get());

        for (entry, clock) in loaded_suite.iter().zip(resolved_clocks) {
            let trace_started = Instant::now();
            let run_result = replay::run_trace_on_session(
                &session,
                entry.trace(),
                fault_policy,
                self.divergence,
                clock,
            )
            .await;
            let trace_elapsed_ms = output::duration_ms(trace_started.elapsed());

            let item = match run_result {
                Err(err) if matches!(err, error::CliError::Interrupted { .. }) => return Err(err),
                Err(err) => {
                    if err.is_divergence() {
                        output::VerifyTraceResultJson::diverged(
                            entry,
                            trace_elapsed_ms,
                            err.to_string(),
                        )
                    } else {
                        output::VerifyTraceResultJson::error(
                            entry,
                            trace_elapsed_ms,
                            err.to_string(),
                        )
                    }
                }
                Ok(run) => {
                    let snapshot = harness::LastChildSnapshot {
                        status: run.status,
                        stdout_tail: run.stdout_tail,
                        stderr_tail: run.stderr_tail,
                    };
                    let (outcome, diag) = match harness::evaluate_child_status(Some(&snapshot)) {
                        sweep::InvariantStatus::Held => (
                            output::VerifyTraceOutcomeJson::Passed,
                            output::HarnessDiagnosticsJson::default(),
                        ),
                        sweep::InvariantStatus::Violated(reason) => (
                            output::VerifyTraceOutcomeJson::Failed { reason },
                            snapshot.to_diagnostics(),
                        ),
                        // `sweep::InvariantStatus` is `#[non_exhaustive]`.
                        _ => (
                            output::VerifyTraceOutcomeJson::Error {
                                reason: "unexpected verify outcome variant".to_owned(),
                            },
                            snapshot.to_diagnostics(),
                        ),
                    };

                    output::VerifyTraceResultJson::from_run(
                        entry,
                        trace_elapsed_ms,
                        outcome,
                        run.sim.broker,
                        diag,
                    )
                }
            };

            report.push(item);

            if report.should_stop(stop_policy) {
                break;
            }
        }

        let (data, outcome, exit_code) = report.finish();
        let envelope = output::CommandEnvelope::new("verify", outcome, started.elapsed(), data);

        formatting.write(&envelope)?;

        Ok(exit_code)
    }
}

#[cfg(test)]
mod tests {
    use pgsim::core::error as core_error;

    use super::*;
    use crate::{Command, try_parse_cli_from};

    const UPSTREAM: &str = "postgres://postgres@127.0.0.1:1/postgres";

    #[test]
    fn verify_parses_flags_and_stop_policy() {
        let parsed = try_parse_cli_from([
            "pgsim",
            "verify",
            "./traces",
            "--upstream",
            UPSTREAM,
            "--divergence",
            "fallback",
            "--fail-fast",
            "--",
            "true",
        ])
        .unwrap();

        match parsed.command {
            Command::Verify(cmd) => {
                assert_eq!(cmd.trace_dir, PathBuf::from("./traces"));
                assert_eq!(cmd.divergence, replay::DivergenceMode::Fallback);
                assert_eq!(
                    stop_policy_from_flag(cmd.fail_fast),
                    scenario::SuiteStopPolicy::FailFast
                );
                assert_eq!(cmd.command, vec!["true"]);
            }
            other => panic!("expected Verify command, got {other:?}"),
        }
    }

    #[test]
    fn verify_report_derives_counts_outcome_and_exit_code() {
        let sample = pgsim::core::trace::Trace::new(
            pgsim::core::ids::Seed(1),
            pgsim::core::policy::ExplorationMode::Scripted,
            vec![pgsim::core::ids::WorkerId(1)],
            Vec::new(),
            Vec::new(),
        )
        .unwrap();
        let entry = suite::TraceSuiteEntry::new("a.trace", "a.trace", sample).unwrap();

        let mut passed_report = VerifyReport::with_capacity(1);
        passed_report.push(output::VerifyTraceResultJson {
            name: entry.name().to_owned(),
            path: entry.path().display().to_string(),
            outcome: output::VerifyTraceOutcomeJson::Passed,
            duration_ms: 10,
            summary: output::RunSummaryJson::default(),
            harness: output::HarnessDiagnosticsJson::default(),
        });
        assert!(!passed_report.should_stop(scenario::SuiteStopPolicy::FailFast));
        let (data, outcome, exit) = passed_report.finish();
        assert_eq!(outcome, "passed");
        assert_eq!(exit, ExitCode::SUCCESS);
        assert_eq!(data.traces_replayed, 1);
        assert_eq!(data.passed_count, 1);
        assert_eq!(data.failed_count, 0);

        let mut failed_report = VerifyReport::with_capacity(2);
        failed_report.push(output::VerifyTraceResultJson {
            name: entry.name().to_owned(),
            path: entry.path().display().to_string(),
            outcome: output::VerifyTraceOutcomeJson::Failed {
                reason: "boom".to_owned(),
            },
            duration_ms: 10,
            summary: output::RunSummaryJson::default(),
            harness: output::HarnessDiagnosticsJson::default(),
        });
        assert!(failed_report.should_stop(scenario::SuiteStopPolicy::FailFast));
        assert!(!failed_report.should_stop(scenario::SuiteStopPolicy::RunAll));
        let (data, outcome, exit) = failed_report.finish();
        assert_eq!(outcome, "failed");
        assert_eq!(exit, ExitCode::from(error::EXIT_DOMAIN_FAILURE));
        assert_eq!(data.failed_count, 1);

        let mut div_report = VerifyReport::with_capacity(1);
        div_report.push(output::VerifyTraceResultJson::diverged(
            &entry,
            5,
            "diverged".to_owned(),
        ));
        let (_, outcome, exit) = div_report.finish();
        assert_eq!(outcome, "failed");
        assert_eq!(exit, ExitCode::from(error::EXIT_RUNTIME_ERROR));
    }

    #[test]
    fn cli_error_maps_trace_load_errors_to_exit_two_without_mirroring() {
        let wrap = |err| error::CliError::Sim(sim_error::SimError::TraceLoadFailed(err));

        let empty = wrap(sim_error::TraceSuiteLoadError::EmptyDir {
            dir: PathBuf::from("empty"),
        });
        assert_eq!(
            empty.exit_code(),
            ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(empty.error_code(), "empty_trace_suite");

        let bad_dir = wrap(sim_error::TraceSuiteLoadError::DirIo {
            path: PathBuf::from("missing"),
            source: std::io::Error::new(std::io::ErrorKind::NotFound, "not found"),
        });
        assert_eq!(
            bad_dir.exit_code(),
            ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(bad_dir.error_code(), "invalid_trace_dir");

        let non_utf8 = wrap(sim_error::TraceSuiteLoadError::NonUtf8FileName {
            path: PathBuf::from("bad.trace"),
        });
        assert_eq!(
            non_utf8.exit_code(),
            ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(non_utf8.error_code(), "non_utf8_trace_filename");

        let bad_file_io = wrap(sim_error::TraceSuiteLoadError::FileIo {
            path: PathBuf::from("traces/unreadable.trace"),
            source: std::io::Error::new(std::io::ErrorKind::PermissionDenied, "denied"),
        });
        assert_eq!(
            bad_file_io.exit_code(),
            ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(bad_file_io.error_code(), "unreadable_trace_file");

        let bad_trace = wrap(sim_error::TraceSuiteLoadError::InvalidTrace {
            path: PathBuf::from("traces/bad.trace"),
            source: core_error::CoreError::UnsupportedTraceVersion {
                found: 99,
                expected: 1,
            },
        });
        assert_eq!(
            bad_trace.exit_code(),
            ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(bad_trace.error_code(), "unsupported_trace_version");

        let sim_div = error::CliError::Sim(sim_error::SimError::Core(
            core_error::CoreError::ScheduleDiverged { expected: None },
        ));
        assert!(sim_div.is_divergence());
        assert_eq!(sim_div.error_code(), "schedule_diverged");

        let sim_choice_div = error::CliError::Sim(sim_error::SimError::Core(
            core_error::CoreError::ChoiceDiverged {
                index: pgsim::core::choice::ChoiceIndex(0),
            },
        ));
        assert!(sim_choice_div.is_divergence());
        assert_eq!(sim_choice_div.error_code(), "choice_diverged");
    }
}
