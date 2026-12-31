//! Shared CLI argument types reused across `pgsim` subcommands.

use std::{borrow::Cow, net::SocketAddr, path::PathBuf, str::FromStr};

use clap::{Args, ValueEnum};
use pgsim::core::{clock, fault, ids, policy::pct};
use pgsim_proxy::config as proxy_config;

use crate::{error, harness};

/// CLI representation of a worker ID accepting both `1` and `w1`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub(crate) struct WorkerIdArg(pub(crate) ids::WorkerId);

impl FromStr for WorkerIdArg {
    type Err = error::CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let digits = raw.strip_prefix('w').unwrap_or(raw);
        let is_valid = !digits.is_empty() && digits.bytes().all(|b| b.is_ascii_digit());

        if !is_valid {
            return Err(error::CliError::InvalidWorkerId {
                raw: raw.to_owned(),
            });
        }

        let id = digits
            .parse::<u32>()
            .map_err(|_| error::CliError::InvalidWorkerId {
                raw: raw.to_owned(),
            })?;

        Ok(Self(ids::WorkerId(id)))
    }
}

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

/// CLI flag selecting how `pgsim-proxy` attributes accepted client connections to logical workers.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum AttributionModeArg {
    /// Only connections presenting startup `application_name=pgsim:<id>` are managed.
    #[default]
    Explicit,
    /// Connections without `pgsim:<id>` attach unbound and rebind on `ParameterStatus`.
    DynamicSession,
    /// Connections without `pgsim:<id>` deterministically receive a minted worker ID.
    AutoAssign,
}

impl AttributionModeArg {
    /// Converts this CLI flag value into a [`proxy_config::AttributionMode`].
    pub(crate) fn to_attribution_mode(self) -> proxy_config::AttributionMode {
        match self {
            Self::Explicit => proxy_config::AttributionMode::Explicit,
            Self::DynamicSession => proxy_config::AttributionMode::DynamicSession,
            Self::AutoAssign => {
                proxy_config::AttributionMode::AutoAssign(proxy_config::AutoAssignConfig::default())
            }
        }
    }
}

/// CLI flag selecting a wire boundary site kind accepted by `pgsim sweep --site-kind`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum SiteKindArg {
    /// Executable frontend query (`Query` or `Execute`).
    ExecutableQuery,
    /// Transaction commit boundary (`COMMIT`, `PREPARE TRANSACTION`, etc.).
    CommitBoundary,
    /// Autocommit write-capable DML/COPY boundary.
    AutocommitDml,
}

impl SiteKindArg {
    /// Converts this CLI flag value into a core [`fault::SiteKind`].
    pub(crate) const fn to_site_kind(self) -> fault::SiteKind {
        match self {
            Self::ExecutableQuery => fault::SiteKind::ExecutableQuery,
            Self::CommitBoundary => fault::SiteKind::CommitBoundary,
            Self::AutocommitDml => fault::SiteKind::AutocommitDml,
        }
    }
}

/// CLI flag selecting the downsampling strategy for `pgsim sweep --max-faults`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum SamplingStrategyArg {
    /// Select evenly spaced indices across the expanded fault list.
    #[default]
    Uniform,
    /// Keep only the first `--max-faults` entries in observation order.
    Prefix,
}

impl SamplingStrategyArg {
    /// Converts this CLI flag value into a core [`fault::SamplingStrategy`].
    pub(crate) const fn to_sampling_strategy(self) -> fault::SamplingStrategy {
        match self {
            Self::Uniform => fault::SamplingStrategy::Uniform,
            Self::Prefix => fault::SamplingStrategy::Prefix,
        }
    }
}

/// CLI flag selecting isolation-level gating for SQLSTATE `40001` fault injection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub(crate) enum FaultPolicyArg {
    /// Permit `40001` only under `REPEATABLE READ` or `SERIALIZABLE` isolation.
    Strict,
    /// Permit `40001` under any isolation level.
    Permissive,
}

impl FaultPolicyArg {
    /// Converts this CLI policy flag into a core [`fault::FaultPolicy`].
    pub(crate) const fn to_fault_policy(self) -> fault::FaultPolicy {
        match self {
            Self::Strict => fault::FaultPolicy::strict(),
            Self::Permissive => fault::FaultPolicy::permissive(),
        }
    }
}

/// CLI flag naming a fault class accepted by `pgsim sweep --fault-kind` and
/// `pgsim fuzz --fault-kind`.
///
/// Flag values and JSON payloads both serialize [`fault::FaultKind`] variants in `snake_case`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum FaultKindArg {
    /// Forward `COMMIT` or autocommit DML, wait for `CommandComplete`, then RST the client socket.
    AmbiguousCommit,
    /// Inject server-side SQLSTATE `40001`.
    SerializationFailure,
    /// Inject server-side SQLSTATE `40P01`.
    DeadlockDetected,
    /// Inject server-side SQLSTATE `55P03`.
    LockNotAvailable,
    /// Inject server-side SQLSTATE `57014`.
    StatementTimeout,
    /// Inject server-side SQLSTATE `25006`.
    ReadOnlyTransaction,
    /// Drop client and backend connections cleanly with synchronous backend teardown.
    Disconnect,
}

impl FaultKindArg {
    /// Converts this CLI flag value into a core [`fault::FaultKind`].
    pub(crate) const fn to_fault_kind(self) -> fault::FaultKind {
        match self {
            Self::AmbiguousCommit => fault::FaultKind::AmbiguousCommit,
            Self::SerializationFailure => fault::FaultKind::SerializationFailure,
            Self::DeadlockDetected => fault::FaultKind::DeadlockDetected,
            Self::LockNotAvailable => fault::FaultKind::LockNotAvailable,
            Self::StatementTimeout => fault::FaultKind::StatementTimeout,
            Self::ReadOnlyTransaction => fault::FaultKind::ReadOnlyTransaction,
            Self::Disconnect => fault::FaultKind::Disconnect,
        }
    }

    /// Maps repeated CLI fault-kind flags into a non-empty, deduplicated [`fault::FaultSet`],
    /// defaulting to [`fault::FaultSet::ALL`] when empty.
    pub(crate) fn resolve_all(args: Vec<Self>) -> fault::FaultSet {
        fault::FaultSet::try_from_iter(args.into_iter().map(Self::to_fault_kind))
            .unwrap_or(fault::FaultSet::ALL)
    }
}

/// Shared `--clock-initial-us` and `--clock-step-us` CLI flags for SQL virtual clock control.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Args)]
pub(crate) struct ClockArgs {
    /// Initial virtual UTC timestamp in microseconds since the Unix epoch.
    ///
    /// Setting either `--clock-initial-us` or `--clock-step-us` enables virtual clock mode.
    #[arg(long)]
    pub(crate) clock_initial_us: Option<i64>,
    /// Automatic virtual clock increment in microseconds applied after every completed step.
    ///
    /// Setting either `--clock-initial-us` or `--clock-step-us` enables virtual clock mode.
    #[arg(long)]
    pub(crate) clock_step_us: Option<u64>,
}

impl ClockArgs {
    /// Resolves CLI clock flags into a [`clock::ClockPolicy`].
    ///
    /// Returns [`clock::ClockPolicy::WallClock`] when neither flag is set.
    pub(crate) fn resolve(self) -> Result<clock::ClockPolicy, error::CliError> {
        self.resolve_or_inherit(None)
    }

    /// Resolves CLI clock flags, inheriting `inherited` when neither flag is set.
    pub(crate) fn resolve_or_inherit(
        self,
        inherited: Option<clock::VirtualClockConfig>,
    ) -> Result<clock::ClockPolicy, error::CliError> {
        match (self.clock_initial_us, self.clock_step_us) {
            (None, None) => {
                Ok(inherited.map_or(clock::ClockPolicy::WallClock, clock::ClockPolicy::Virtual))
            }
            (initial_us, step_us) => {
                let base = inherited.unwrap_or_default();
                let initial = match initial_us {
                    Some(micros) => clock::SimTimestamp::from_epoch_micros(micros)?,
                    None => base.initial,
                };
                let step_advance = match step_us {
                    Some(micros) => clock::ClockDelta::from_micros(micros),
                    None => base.step_advance,
                };

                Ok(clock::ClockPolicy::Virtual(clock::VirtualClockConfig::new(
                    initial,
                    step_advance,
                )))
            }
        }
    }
}

/// Validated PCT scheduling parameters parsed from [`PctArgs`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct ResolvedPctArgs {
    /// Deterministic RNG seed for PCT scheduling and trace metadata.
    pub(crate) seed: ids::Seed,
    /// Materialized PCT scheduler configuration.
    pub(crate) config: pct::PctConfig,
}

/// Shared `--seed`, `--max-preemptions`, and `--yield-budget` CLI flags for PCT runs.
#[derive(Debug, Clone, Copy, Args)]
pub(crate) struct PctArgs {
    /// Deterministic RNG seed for PCT scheduling and trace metadata.
    #[arg(long, default_value_t = 0)]
    pub(crate) seed: u64,
    /// Maximum PCT priority-change points (preemptions).
    #[arg(long, default_value_t = ids::DEFAULT_PREEMPTION_BOUND)]
    pub(crate) max_preemptions: u32,
    /// Consecutive-step yield budget preventing spin-poller starvation (must be >= 1).
    #[arg(long, default_value_t = ids::YieldBudget::DEFAULT)]
    pub(crate) yield_budget: ids::YieldBudget,
}

impl PctArgs {
    /// Builds a [`ResolvedPctArgs`] from the clap-validated flags.
    pub(crate) fn resolve(self) -> ResolvedPctArgs {
        let seed = ids::Seed(self.seed);
        let max_preemptions = ids::PreemptionBound(self.max_preemptions);
        let config = pct::PctConfig::with_params(
            seed,
            max_preemptions,
            ids::EstimatedSteps::DEFAULT,
            self.yield_budget,
        );

        ResolvedPctArgs { seed, config }
    }
}

/// Parsed external harness flags ready for command execution.
#[derive(Debug, Clone)]
pub(crate) struct ParsedHarnessArgs {
    /// Non-empty external harness command executed after `--`.
    pub(crate) command: harness::HarnessCommand,
    /// Parsed upstream PostgreSQL endpoint.
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Optional SQL executed once on the control connection before the first run and before
    /// `--reset-sql`.
    pub(crate) setup_sql: Option<String>,
    /// Optional SQL executed on the control connection before every run.
    pub(crate) reset_sql: Option<String>,
    /// Connection-to-worker attribution mode passed to the simulation proxy.
    pub(crate) attribution: proxy_config::AttributionMode,
    /// Optional virtual clock flags (`--clock-initial-us`, `--clock-step-us`).
    pub(crate) clock: ClockArgs,
    /// Optional destination path for the failing or minimized `.trace` v1 JSON file.
    pub(crate) trace_out: Option<PathBuf>,
}

/// Shared flags for subcommands executing an external harness command per simulation run.
#[derive(Debug, Clone, Args)]
#[command(after_help = "\
Environment variables passed to the harness command after `--`:
  PGSIM_PROXY_URL      Proxy PostgreSQL URL (contains credentials verbatim)
  PGSIM_PROXY_ADDR     Bound TCP host:port of the PostgreSQL proxy listener
  PGSIM_RPC_ADDR       Bound TCP host:port of the NDJSON Control RPC listener
  PGSIM_UPSTREAM_URL   Original upstream PostgreSQL URL (contains credentials verbatim)
  PGSIM_RUN_INDEX      Zero-based monotonic run index within this command
  PGSIM_PHASE          baseline | fault | shrink | explore | fuzz | replay
  PGSIM_WORKERS        Comma-separated active worker IDs during shrink/replay (unset otherwise)")]
pub(crate) struct ExternalHarnessArgs {
    /// Upstream PostgreSQL connection URL (falls back to `DATABASE_URL`).
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Optional SQL executed once on the control connection before the first run and before
    /// `--reset-sql`.
    #[arg(long)]
    pub(crate) setup_sql: Option<String>,
    /// Optional SQL executed on the control connection before each run.
    #[arg(long)]
    pub(crate) reset_sql: Option<String>,
    /// How `pgsim-proxy` attributes accepted client connections to logical workers.
    #[arg(long, value_enum, default_value_t = AttributionModeArg::Explicit)]
    pub(crate) attribution: AttributionModeArg,
    /// Virtual SQL clock flags (`--clock-initial-us`, `--clock-step-us`).
    #[command(flatten)]
    pub(crate) clock: ClockArgs,
    /// Optional destination path for the failing or minimized `.trace` v1 JSON file.
    #[arg(long)]
    pub(crate) trace_out: Option<PathBuf>,
    /// External harness command executed after `--` against each fresh proxy instance.
    #[arg(last = true, required = true)]
    pub(crate) command: Vec<String>,
}

impl ExternalHarnessArgs {
    /// Parses the raw command vector into a non-empty [`harness::HarnessCommand`].
    pub(crate) fn parse_command(self) -> Result<ParsedHarnessArgs, error::CliError> {
        let command = harness::HarnessCommand::try_from(self.command)?;

        Ok(ParsedHarnessArgs {
            command,
            upstream: self.upstream,
            setup_sql: self.setup_sql,
            reset_sql: self.reset_sql,
            attribution: self.attribution.to_attribution_mode(),
            clock: self.clock,
            trace_out: self.trace_out,
        })
    }
}

/// Shared listener, upstream, fault policy, and output flags for `proxy` and `replay`.
#[derive(Debug, Clone, Args)]
pub(crate) struct ServerListenArgs {
    /// Local listen address for proxied PostgreSQL connections.
    #[arg(long, default_value = "127.0.0.1:6432")]
    pub(crate) listen: SocketAddr,
    /// Local listen address for the NDJSON Control RPC server.
    #[arg(long, default_value = "127.0.0.1:6433")]
    pub(crate) rpc_listen: SocketAddr,
    /// Upstream PostgreSQL connection URL (falls back to `DATABASE_URL`).
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Optional SQL executed once on the control connection before listeners start (or before the
    /// first run) and before `--reset-sql`.
    #[arg(long)]
    pub(crate) setup_sql: Option<String>,
    /// Optional SQL executed on the control connection before listeners start (sidecar mode) or
    /// before the run (one-shot `replay -- <cmd>`).
    #[arg(long)]
    pub(crate) reset_sql: Option<String>,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = FaultPolicyArg::Strict)]
    pub(crate) fault_policy: FaultPolicyArg,
    /// How `pgsim-proxy` attributes accepted client connections to logical workers.
    #[arg(long, value_enum, default_value_t = AttributionModeArg::Explicit)]
    pub(crate) attribution: AttributionModeArg,
    /// Virtual SQL clock flags (`--clock-initial-us`, `--clock-step-us`).
    #[command(flatten)]
    pub(crate) clock: ClockArgs,
    /// Optional output path for the redacted `.trace` v1 JSON file.
    ///
    /// Sidecar `proxy` / `replay` (without `-- <cmd>`) write `--trace-out` on completion.
    /// One-shot `replay -- <cmd>` writes `--trace-out` only when the replayed run fails
    /// (`outcome: "failed"`), skipping it on `passed` and strict divergence errors.
    #[arg(long)]
    pub(crate) trace_out: Option<PathBuf>,
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    use super::*;

    #[test]
    fn clock_args_resolve_and_inherit() {
        let none = ClockArgs {
            clock_initial_us: None,
            clock_step_us: None,
        };
        assert_eq!(none.resolve().unwrap(), clock::ClockPolicy::WallClock);

        let inherited = clock::VirtualClockConfig::new(
            clock::SimTimestamp::from_epoch_secs(500).unwrap(),
            clock::ClockDelta::from_micros(42),
        );
        assert_eq!(
            none.resolve_or_inherit(Some(inherited)).unwrap(),
            clock::ClockPolicy::Virtual(inherited)
        );

        let step_only = ClockArgs {
            clock_initial_us: None,
            clock_step_us: Some(1_000),
        };
        assert_eq!(
            step_only.resolve().unwrap(),
            clock::ClockPolicy::Virtual(clock::VirtualClockConfig::new(
                clock::SimTimestamp::DEFAULT,
                clock::ClockDelta::from_micros(1_000),
            ))
        );
        assert_eq!(
            step_only.resolve_or_inherit(Some(inherited)).unwrap(),
            clock::ClockPolicy::Virtual(clock::VirtualClockConfig::new(
                inherited.initial,
                clock::ClockDelta::from_micros(1_000),
            ))
        );

        let bad_initial = ClockArgs {
            clock_initial_us: Some(-1),
            clock_step_us: None,
        };
        assert!(bad_initial.resolve().is_err());
    }

    #[test]
    fn worker_id_arg_accepts_numeric_and_prefixed_ids() {
        assert_eq!(WorkerIdArg::from_str("0").unwrap().0, ids::WorkerId(0));
        assert_eq!(WorkerIdArg::from_str("7").unwrap().0, ids::WorkerId(7));
        assert_eq!(WorkerIdArg::from_str("w12").unwrap().0, ids::WorkerId(12));
        assert!(WorkerIdArg::from_str("").is_err());
        assert!(WorkerIdArg::from_str("w").is_err());
        assert!(WorkerIdArg::from_str("W1").is_err());
        assert!(WorkerIdArg::from_str("+1").is_err());
        assert!(WorkerIdArg::from_str("w+1").is_err());
    }

    #[test]
    fn help_output_hides_database_url_env_values() {
        use clap::CommandFactory as _;

        let mut cmd = crate::Cli::command();
        for sub in [
            "doctor", "proxy", "replay", "verify", "sweep", "shrink", "explore", "fuzz",
        ] {
            let subcmd = cmd.find_subcommand_mut(sub).unwrap();
            let arg = subcmd
                .get_arguments()
                .find(|a| a.get_id() == "upstream")
                .unwrap();
            assert!(
                arg.is_hide_env_values_set(),
                "subcommand `{sub}` must set hide_env_values on --upstream"
            );
        }
    }

    fn assert_cli_parse_error(args: &[&str], needle: &str) {
        let err = crate::Cli::try_parse_from(args)
            .unwrap_err()
            .to_string()
            .to_ascii_lowercase();
        assert!(
            err.contains(&needle.to_ascii_lowercase()),
            "expected `{needle}` in parse error for {args:?}, got:\n{err}"
        );
    }

    #[test]
    fn cli_try_parse_rejects_invalid_proxy_replay_and_sweep_args() {
        let upstream = "postgres://postgres@127.0.0.1:1/postgres";
        let cases: &[(&[&str], &str)] = &[
            (
                &[
                    "pgsim",
                    "proxy",
                    "--upstream",
                    upstream,
                    "--fault",
                    "+1:0:disconnect",
                ],
                "fault",
            ),
            (
                &[
                    "pgsim",
                    "proxy",
                    "--upstream",
                    upstream,
                    "--yield-budget",
                    "0",
                ],
                "yield-budget",
            ),
            (
                &[
                    "pgsim",
                    "replay",
                    "/nonexistent/missing.trace",
                    "--upstream",
                    upstream,
                    "--divergence",
                    "bogus",
                ],
                "divergence",
            ),
            (
                &[
                    "pgsim",
                    "sweep",
                    "--upstream",
                    upstream,
                    "--fault-kind",
                    "not_a_fault",
                    "--",
                    "true",
                ],
                "not_a_fault",
            ),
            (
                &[
                    "pgsim",
                    "sweep",
                    "--upstream",
                    upstream,
                    "--fingerprint",
                    "0xnot_hex",
                    "--",
                    "true",
                ],
                "0xnot_hex",
            ),
        ];

        for &(args, needle) in cases {
            assert_cli_parse_error(args, needle);
        }
    }

    #[test]
    fn cli_try_parse_rejects_invalid_explore_and_fuzz_args() {
        let upstream = "postgres://postgres@127.0.0.1:1/postgres";
        let cases: &[(&[&str], &str)] = &[
            (
                &[
                    "pgsim",
                    "explore",
                    "--upstream",
                    upstream,
                    "--max-choice-runs",
                    "0",
                    "--",
                    "true",
                ],
                "--max-choice-runs",
            ),
            (
                &[
                    "pgsim",
                    "explore",
                    "--upstream",
                    upstream,
                    "--max-dpor-runs",
                    "0",
                    "--",
                    "true",
                ],
                "--max-dpor-runs",
            ),
            (
                &[
                    "pgsim",
                    "fuzz",
                    "--upstream",
                    upstream,
                    "--max-iterations",
                    "0",
                    "--",
                    "true",
                ],
                "--max-iterations",
            ),
            (
                &[
                    "pgsim",
                    "fuzz",
                    "--upstream",
                    upstream,
                    "--yield-budget",
                    "0",
                    "--",
                    "true",
                ],
                "yield",
            ),
        ];

        for &(args, needle) in cases {
            assert_cli_parse_error(args, needle);
        }
    }

    #[test]
    fn attribution_flag_parses_on_all_supported_subcommands() {
        let upstream = "postgres://postgres@127.0.0.1:1/postgres";
        let commands: &[(&str, &[&str])] = &[
            ("proxy", &["pgsim", "proxy", "--upstream", upstream]),
            (
                "replay",
                &["pgsim", "replay", "in.trace", "--upstream", upstream],
            ),
            (
                "replay_oneshot",
                &[
                    "pgsim",
                    "replay",
                    "in.trace",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "dynamic_session",
                    "--",
                    "true",
                ],
            ),
            (
                "sweep",
                &[
                    "pgsim",
                    "sweep",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "auto_assign",
                    "--",
                    "true",
                ],
            ),
            (
                "shrink",
                &[
                    "pgsim",
                    "shrink",
                    "in.trace",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "dynamic_session",
                    "--",
                    "true",
                ],
            ),
            (
                "explore",
                &[
                    "pgsim",
                    "explore",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "auto_assign",
                    "--",
                    "true",
                ],
            ),
            (
                "fuzz",
                &[
                    "pgsim",
                    "fuzz",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "dynamic_session",
                    "--",
                    "true",
                ],
            ),
            (
                "verify",
                &[
                    "pgsim",
                    "verify",
                    "./traces",
                    "--upstream",
                    upstream,
                    "--attribution",
                    "auto_assign",
                    "--",
                    "true",
                ],
            ),
        ];

        for &(label, base_argv) in commands {
            let cli = crate::Cli::try_parse_from(base_argv)
                .unwrap_or_else(|e| panic!("failed parsing {label}: {e}"));
            match cli.command {
                crate::Command::Proxy(cmd) => {
                    assert_eq!(cmd.server.attribution, AttributionModeArg::Explicit);
                }
                crate::Command::Replay(cmd) => {
                    let expected = if label == "replay_oneshot" {
                        AttributionModeArg::DynamicSession
                    } else {
                        AttributionModeArg::Explicit
                    };
                    assert_eq!(cmd.server.attribution, expected);
                }
                crate::Command::Sweep(cmd) => {
                    assert_eq!(cmd.harness.attribution, AttributionModeArg::AutoAssign);
                }
                crate::Command::Shrink(cmd) => {
                    assert_eq!(cmd.harness.attribution, AttributionModeArg::DynamicSession);
                }
                crate::Command::Explore(cmd) => {
                    assert_eq!(cmd.harness.attribution, AttributionModeArg::AutoAssign);
                }
                crate::Command::Fuzz(cmd) => {
                    assert_eq!(cmd.harness.attribution, AttributionModeArg::DynamicSession);
                }
                crate::Command::Verify(cmd) => {
                    assert_eq!(cmd.attribution, AttributionModeArg::AutoAssign);
                }
                other => panic!("unexpected command variant for {label}: {other:?}"),
            }
        }

        assert_cli_parse_error(
            &[
                "pgsim",
                "proxy",
                "--upstream",
                upstream,
                "--attribution",
                "invalid_mode",
            ],
            "invalid_mode",
        );
    }
}
