//! Shared CLI argument types reused across `pgsim` subcommands.

use std::{borrow::Cow, net::SocketAddr, path::PathBuf, str::FromStr};

use clap::{Args, ValueEnum};
use pgsim::core::{clock, effect, fault, ids, policy::pct, trace};
use pgsim_proxy::{config as proxy_config, tls};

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

/// CLI representation of a single `--external-fault` argument.
///
/// Accepts both `<worker>:<occurrence>:<fault>` (wildcard label) and
/// `<worker>:<label>:<occurrence>:<fault>`, with bare numeric or `w`-prefixed worker IDs.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ExternalFaultSpecArg(pub(crate) effect::ScheduledExternalFault);

impl FromStr for ExternalFaultSpecArg {
    type Err = error::CliError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        effect::ScheduledExternalFault::from_str(raw)
            .map(Self)
            .map_err(|err| error::CliError::InvalidExternalFaultSpec {
                raw: raw.to_owned(),
                reason: err.to_string(),
            })
    }
}

/// Resolves CLI `--external-fault` overrides into an [`effect::ExternalFaultPlan`].
///
/// When `cli_faults` is empty and `recorded` is `Some`, inherits
/// [`trace::Trace::to_external_fault_plan`]. When `cli_faults` is non-empty, replaces the inherited
/// plan with the explicitly supplied faults.
pub(crate) fn resolve_external_fault_plan(
    cli_faults: &[ExternalFaultSpecArg],
    recorded: Option<&trace::Trace>,
) -> Result<effect::ExternalFaultPlan, error::CliError> {
    if !cli_faults.is_empty() {
        return Ok(effect::ExternalFaultPlan::new(
            cli_faults.iter().map(|spec| spec.0.clone()).collect(),
        ));
    }

    match recorded {
        Some(tr) => Ok(tr.to_external_fault_plan()?),
        None => Ok(effect::ExternalFaultPlan::empty()),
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

/// CLI flag selecting upstream TLS mode for proxy-to-PostgreSQL and control connections.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
#[value(rename_all = "snake_case")]
pub(crate) enum UpstreamTlsModeArg {
    /// Connect to upstream PostgreSQL over plaintext TCP.
    #[default]
    Disabled,
    /// Encrypt upstream traffic without verifying the server certificate (`sslmode=require`).
    Require,
    /// Verify the upstream CA chain without matching the hostname or IP (`sslmode=verify-ca`).
    VerifyCa,
    /// Verify both the upstream CA chain and hostname/IP via WebPKI (`sslmode=verify-full`).
    VerifyFull,
}

/// Shared upstream and client TLS CLI flags parsed into a validated [`tls::TlsPolicy`].
#[derive(Debug, Clone, Default, PartialEq, Eq, Args)]
pub(crate) struct TlsArgs {
    /// Upstream TLS mode for proxy-to-PostgreSQL and control connections.
    #[arg(long, value_enum, default_value_t = UpstreamTlsModeArg::Disabled)]
    pub(crate) upstream_tls: UpstreamTlsModeArg,
    /// Optional PEM root CA bundle for `--upstream-tls verify_ca|verify_full`.
    #[arg(long)]
    pub(crate) upstream_ca_cert: Option<PathBuf>,
    /// PEM certificate chain for client-facing TLS termination (requires `--client-tls-key`).
    #[arg(long)]
    pub(crate) client_tls_cert: Option<PathBuf>,
    /// PEM private key for client-facing TLS termination (requires `--client-tls-cert`).
    #[arg(long)]
    pub(crate) client_tls_key: Option<PathBuf>,
}

impl TlsArgs {
    /// Validates flag combinations and parses PEM inputs into a [`tls::TlsPolicy`].
    pub(crate) fn resolve(
        &self,
        upstream: &proxy_config::UpstreamEndpoint,
    ) -> Result<tls::TlsPolicy, error::CliError> {
        let client_pair = match (&self.client_tls_cert, &self.client_tls_key) {
            (None, None) => None,
            (Some(cert), Some(key)) => Some((cert.as_path(), key.as_path())),
            (Some(_), None) => {
                return Err(error::TlsFlagError::MissingClientKey.into());
            }
            (None, Some(_)) => {
                return Err(error::TlsFlagError::MissingClientCert.into());
            }
        };

        if matches!(self.upstream_tls, UpstreamTlsModeArg::Disabled)
            && self.upstream_ca_cert.is_some()
        {
            return Err(error::TlsFlagError::CaCertWithDisabled.into());
        }

        if matches!(self.upstream_tls, UpstreamTlsModeArg::Require)
            && self.upstream_ca_cert.is_some()
        {
            return Err(error::TlsFlagError::CaCertWithRequire.into());
        }

        self.resolve_platform(upstream, client_pair)
    }

    #[cfg(feature = "tls")]
    fn resolve_platform(
        &self,
        upstream: &proxy_config::UpstreamEndpoint,
        client_pair: Option<(&std::path::Path, &std::path::Path)>,
    ) -> Result<tls::TlsPolicy, error::CliError> {
        let upstream_tls = match self.upstream_tls {
            UpstreamTlsModeArg::Disabled => Ok(tls::UpstreamTls::Disabled),
            UpstreamTlsModeArg::Require => {
                let host = require_upstream_host(upstream)?;
                tls::UpstreamTls::require(host)
            }
            UpstreamTlsModeArg::VerifyCa => {
                let host = require_upstream_host(upstream)?;
                match self.upstream_ca_cert.as_deref() {
                    Some(ca_path) => tls::UpstreamTls::verify_ca_pem_file(host, ca_path),
                    None => tls::UpstreamTls::verify_ca_system(host),
                }
            }
            UpstreamTlsModeArg::VerifyFull => {
                let host = require_upstream_host(upstream)?;
                match self.upstream_ca_cert.as_deref() {
                    Some(ca_path) => tls::UpstreamTls::verify_full_pem_file(host, ca_path),
                    None => tls::UpstreamTls::verify_full_system(host),
                }
            }
        }
        .map_err(error::CliError::Tls)?;

        let client_tls = match client_pair {
            None => tls::ClientTls::Decline,
            Some((cert_path, key_path)) => {
                let server = tls::VerifiedServerTls::from_pem_files(cert_path, key_path)
                    .map_err(error::CliError::Tls)?;
                tls::ClientTls::Terminate(server)
            }
        };

        Ok(tls::TlsPolicy::new()
            .with_upstream(upstream_tls)
            .with_client(client_tls))
    }

    #[cfg(not(feature = "tls"))]
    fn resolve_platform(
        &self,
        _upstream: &proxy_config::UpstreamEndpoint,
        client_pair: Option<(&std::path::Path, &std::path::Path)>,
    ) -> Result<tls::TlsPolicy, error::CliError> {
        if !matches!(self.upstream_tls, UpstreamTlsModeArg::Disabled) || client_pair.is_some() {
            return Err(error::CliError::Tls(tls::TlsError::FeatureDisabled));
        }

        Ok(tls::TlsPolicy::default())
    }
}

#[cfg(feature = "tls")]
fn require_upstream_host(
    upstream: &proxy_config::UpstreamEndpoint,
) -> Result<&str, error::CliError> {
    upstream
        .host()
        .ok_or_else(|| error::TlsFlagError::UnixSocketUnsupported.into())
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

/// Shared upstream endpoint and TLS flags flattened into `doctor` and [`CommonProxyArgs`].
#[derive(Debug, Clone, Args)]
pub(crate) struct UpstreamArgs {
    /// Upstream PostgreSQL connection URL (falls back to `DATABASE_URL`).
    #[arg(long, env = "DATABASE_URL", hide_env_values = true)]
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Upstream and client TLS flags.
    #[command(flatten)]
    pub(crate) tls: TlsArgs,
}

/// Shared proxy, control SQL, attribution, virtual clock, and external-fault flags flattened into
/// `HarnessBaseArgs` and `ServerListenArgs`.
#[derive(Debug, Clone, Args)]
pub(crate) struct CommonProxyArgs {
    /// Upstream PostgreSQL URL and TLS flags.
    #[command(flatten)]
    pub(crate) target: UpstreamArgs,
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
    /// Optional repeatable external side-effect fault schedule in `<worker>:<occurrence>:<fault>`
    /// or `<worker>:<label>:<occurrence>:<fault>` format.
    #[arg(long = "external-fault")]
    pub(crate) external_faults: Vec<ExternalFaultSpecArg>,
}

/// Validated base proxy configuration whose trace-inheritable clock and external-fault overrides
/// have not yet been resolved against a recorded trace.
pub(crate) struct ResolvedProxyBase {
    /// Parsed upstream PostgreSQL endpoint.
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Validated upstream and client TLS policy.
    pub(crate) tls: tls::TlsPolicy,
    /// Connection-to-worker attribution mode.
    pub(crate) attribution: proxy_config::AttributionMode,
    /// Optional one-time setup SQL executed before the first run.
    pub(crate) setup_sql: Option<String>,
    /// Optional reset SQL executed before each run.
    pub(crate) reset_sql: Option<String>,
    clock_args: ClockArgs,
    external_faults: Vec<ExternalFaultSpecArg>,
}

impl ResolvedProxyBase {
    /// Resolves deferred clock and external-fault overrides against an optional recorded trace.
    pub(crate) fn resolve_for_trace(
        &self,
        recorded: Option<&trace::Trace>,
    ) -> Result<(clock::ClockPolicy, effect::ExternalFaultPlan), error::CliError> {
        let clock = match recorded {
            Some(tr) => self.clock_args.resolve_or_inherit(tr.clock())?,
            None => self.clock_args.resolve()?,
        };
        let external_faults = resolve_external_fault_plan(&self.external_faults, recorded)?;

        Ok((clock, external_faults))
    }

    /// Resolves all deferred trace-inheritable overrides into a [`ResolvedProxyConfig`].
    pub(crate) fn resolve(
        self,
        recorded: Option<&trace::Trace>,
    ) -> Result<ResolvedProxyConfig, error::CliError> {
        let (clock, external_faults) = self.resolve_for_trace(recorded)?;

        Ok(ResolvedProxyConfig {
            upstream: self.upstream,
            tls: self.tls,
            attribution: self.attribution,
            clock,
            external_faults,
            setup_sql: self.setup_sql,
            reset_sql: self.reset_sql,
        })
    }

    /// Builds an [`harness::ExternalHarness`] from this validated base configuration, runs
    /// optional one-time `setup_sql`, and returns the ready session.
    ///
    /// Configures default wall-clock and empty external-fault settings for the session; callers
    /// executing multiple traces resolve and pass per-trace overrides explicitly via
    /// [`Self::resolve_for_trace`].
    pub(crate) async fn prepare_harness(
        self,
        command: harness::HarnessCommand,
    ) -> Result<harness::HarnessSession, error::CliError> {
        ResolvedProxyConfig {
            upstream: self.upstream,
            tls: self.tls,
            attribution: self.attribution,
            clock: clock::ClockPolicy::WallClock,
            external_faults: effect::ExternalFaultPlan::empty(),
            setup_sql: self.setup_sql,
            reset_sql: self.reset_sql,
        }
        .prepare_harness(command)
        .await
    }
}

/// Fully validated proxy configuration with clock and external-fault overrides resolved.
pub(crate) struct ResolvedProxyConfig {
    /// Parsed upstream PostgreSQL endpoint.
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Validated upstream and client TLS policy.
    pub(crate) tls: tls::TlsPolicy,
    /// Connection-to-worker attribution mode.
    pub(crate) attribution: proxy_config::AttributionMode,
    /// Resolved SQL clock policy.
    pub(crate) clock: clock::ClockPolicy,
    /// Resolved external side-effect fault plan.
    pub(crate) external_faults: effect::ExternalFaultPlan,
    /// Optional one-time setup SQL executed before the first run.
    pub(crate) setup_sql: Option<String>,
    /// Optional reset SQL executed before each run.
    pub(crate) reset_sql: Option<String>,
}

impl ResolvedProxyConfig {
    /// Builds an [`harness::ExternalHarness`] with this resolved configuration, runs optional
    /// one-time `setup_sql`, and returns the ready session.
    pub(crate) async fn prepare_harness(
        self,
        command: harness::HarnessCommand,
    ) -> Result<harness::HarnessSession, error::CliError> {
        let ext_harness = harness::ExternalHarness::new(command, self.upstream)
            .with_reset_sql(self.reset_sql)
            .with_attribution(self.attribution)
            .with_clock(self.clock)
            .with_tls(self.tls)
            .with_external_faults(self.external_faults);

        ext_harness.run_setup_sql(self.setup_sql.as_deref()).await?;

        Ok(harness::HarnessSession::new(ext_harness))
    }
}

/// Resolved external harness session plus retained CLI metadata.
pub(crate) struct PreparedHarness {
    /// Ready-to-run harness session (with `setup_sql` already executed).
    pub(crate) session: harness::HarnessSession,
    /// Parsed upstream PostgreSQL endpoint (retained for follow-up command formatting).
    pub(crate) upstream: proxy_config::UpstreamEndpoint,
    /// Optional destination path for the failing or minimized `.trace` v1 JSON file.
    pub(crate) trace_out: Option<PathBuf>,
}

/// Parsed external harness flags ready for command execution.
#[derive(Debug, Clone)]
pub(crate) struct ParsedHarnessArgs {
    /// Non-empty external harness command executed after `--`.
    pub(crate) command: harness::HarnessCommand,
    /// Shared proxy, SQL, attribution, clock, TLS, and external-fault flags.
    pub(crate) proxy: CommonProxyArgs,
    /// Optional destination path for the failing or minimized `.trace` v1 JSON file.
    pub(crate) trace_out: Option<PathBuf>,
}

impl ParsedHarnessArgs {
    /// Resolves clock, TLS, and external-fault settings (inheriting from `recorded` when
    /// provided), executes optional one-time `--setup-sql`, and returns a [`PreparedHarness`].
    pub(crate) async fn build_session(
        self,
        recorded: Option<&trace::Trace>,
    ) -> Result<PreparedHarness, error::CliError> {
        let resolved = self.proxy.resolve_base()?.resolve(recorded)?;
        let upstream = resolved.upstream.clone();
        let session = resolved.prepare_harness(self.command).await?;

        Ok(PreparedHarness {
            session,
            upstream,
            trace_out: self.trace_out,
        })
    }
}

impl CommonProxyArgs {
    /// Validates TLS configuration and converts fixed proxy flags into a [`ResolvedProxyBase`],
    /// deferring trace-inheritable clock and external-fault resolution.
    pub(crate) fn resolve_base(self) -> Result<ResolvedProxyBase, error::CliError> {
        let tls = self.target.tls.resolve(&self.target.upstream)?;

        Ok(ResolvedProxyBase {
            upstream: self.target.upstream,
            tls,
            attribution: self.attribution.to_attribution_mode(),
            setup_sql: self.setup_sql,
            reset_sql: self.reset_sql,
            clock_args: self.clock,
            external_faults: self.external_faults,
        })
    }
}

/// Shared proxy and external harness command flags flattened into `ExternalHarnessArgs` and
/// `VerifyCmd`.
#[derive(Debug, Clone, Args)]
pub(crate) struct HarnessBaseArgs {
    /// Shared proxy, control SQL, attribution, clock, TLS, and external-fault flags.
    #[command(flatten)]
    pub(crate) proxy: CommonProxyArgs,
    /// External harness command executed after `--` against each fresh proxy instance.
    #[arg(last = true, required = true)]
    pub(crate) command: Vec<String>,
}

impl HarnessBaseArgs {
    /// Parses the raw command vector into a non-empty [`harness::HarnessCommand`] paired with
    /// the proxy flags and optional `trace_out`.
    pub(crate) fn parse_command(
        self,
        trace_out: Option<PathBuf>,
    ) -> Result<ParsedHarnessArgs, error::CliError> {
        let command = harness::HarnessCommand::try_from(self.command)?;

        Ok(ParsedHarnessArgs {
            command,
            proxy: self.proxy,
            trace_out,
        })
    }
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
    /// Shared proxy and external harness command flags.
    #[command(flatten)]
    pub(crate) base: HarnessBaseArgs,
    /// Optional destination path for the failing or minimized `.trace` v1 JSON file.
    #[arg(long)]
    pub(crate) trace_out: Option<PathBuf>,
}

impl ExternalHarnessArgs {
    /// Parses the raw command vector into a non-empty [`harness::HarnessCommand`].
    pub(crate) fn parse_command(self) -> Result<ParsedHarnessArgs, error::CliError> {
        self.base.parse_command(self.trace_out)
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
    /// Shared proxy, control SQL, attribution, clock, TLS, and external-fault flags.
    #[command(flatten)]
    pub(crate) proxy: CommonProxyArgs,
    /// Isolation-level gating policy for SQLSTATE `40001` injection.
    #[arg(long, value_enum, default_value_t = FaultPolicyArg::Strict)]
    pub(crate) fault_policy: FaultPolicyArg,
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
                    assert_eq!(cmd.server.proxy.attribution, AttributionModeArg::Explicit);
                }
                crate::Command::Replay(cmd) => {
                    let expected = if label == "replay_oneshot" {
                        AttributionModeArg::DynamicSession
                    } else {
                        AttributionModeArg::Explicit
                    };
                    assert_eq!(cmd.server.proxy.attribution, expected);
                }
                crate::Command::Sweep(cmd) => {
                    assert_eq!(
                        cmd.harness.base.proxy.attribution,
                        AttributionModeArg::AutoAssign
                    );
                }
                crate::Command::Shrink(cmd) => {
                    assert_eq!(
                        cmd.harness.base.proxy.attribution,
                        AttributionModeArg::DynamicSession
                    );
                }
                crate::Command::Explore(cmd) => {
                    assert_eq!(
                        cmd.harness.base.proxy.attribution,
                        AttributionModeArg::AutoAssign
                    );
                }
                crate::Command::Fuzz(cmd) => {
                    assert_eq!(
                        cmd.harness.base.proxy.attribution,
                        AttributionModeArg::DynamicSession
                    );
                }
                crate::Command::Verify(cmd) => {
                    assert_eq!(cmd.base.proxy.attribution, AttributionModeArg::AutoAssign);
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

    #[test]
    fn tls_args_enforce_parse_time_invariants_and_exit_two() {
        let upstream: proxy_config::UpstreamEndpoint =
            "postgres://postgres@localhost:5432/postgres"
                .parse()
                .unwrap();

        let default = TlsArgs::default();
        assert_eq!(
            default.resolve(&upstream).unwrap(),
            tls::TlsPolicy::default()
        );

        let cert_only = TlsArgs {
            client_tls_cert: Some(PathBuf::from("cert.pem")),
            ..TlsArgs::default()
        };
        let err = cert_only.resolve(&upstream).unwrap_err();
        assert!(matches!(
            err,
            error::CliError::InvalidTlsFlags(error::TlsFlagError::MissingClientKey)
        ));
        assert_eq!(
            err.exit_code(),
            std::process::ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(err.error_code(), "invalid_tls_config");

        let key_only = TlsArgs {
            client_tls_key: Some(PathBuf::from("key.pem")),
            ..TlsArgs::default()
        };
        assert!(matches!(
            key_only.resolve(&upstream).unwrap_err(),
            error::CliError::InvalidTlsFlags(error::TlsFlagError::MissingClientCert)
        ));

        let ca_with_disabled = TlsArgs {
            upstream_tls: UpstreamTlsModeArg::Disabled,
            upstream_ca_cert: Some(PathBuf::from("ca.pem")),
            ..TlsArgs::default()
        };
        assert!(matches!(
            ca_with_disabled.resolve(&upstream).unwrap_err(),
            error::CliError::InvalidTlsFlags(error::TlsFlagError::CaCertWithDisabled)
        ));

        let ca_with_require = TlsArgs {
            upstream_tls: UpstreamTlsModeArg::Require,
            upstream_ca_cert: Some(PathBuf::from("ca.pem")),
            ..TlsArgs::default()
        };
        assert!(matches!(
            ca_with_require.resolve(&upstream).unwrap_err(),
            error::CliError::InvalidTlsFlags(error::TlsFlagError::CaCertWithRequire)
        ));

        let missing_ca = TlsArgs {
            upstream_tls: UpstreamTlsModeArg::VerifyFull,
            upstream_ca_cert: Some(PathBuf::from("/nonexistent/ca.pem")),
            ..TlsArgs::default()
        };
        let missing_err = missing_ca.resolve(&upstream).unwrap_err();
        assert_eq!(
            missing_err.exit_code(),
            std::process::ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(missing_err.error_code(), "invalid_tls_config");
        #[cfg(feature = "tls")]
        assert!(matches!(
            missing_err,
            error::CliError::Tls(tls::TlsError::ReadPem { .. })
        ));
        #[cfg(not(feature = "tls"))]
        assert!(matches!(
            missing_err,
            error::CliError::Tls(tls::TlsError::FeatureDisabled)
        ));

        let unix: proxy_config::UpstreamEndpoint =
            "postgres://postgres@/postgres?host=/var/run/postgresql"
                .parse()
                .unwrap();
        let unix_tls = TlsArgs {
            upstream_tls: UpstreamTlsModeArg::Require,
            ..TlsArgs::default()
        };
        let unix_err = unix_tls.resolve(&unix).unwrap_err();
        assert_eq!(
            unix_err.exit_code(),
            std::process::ExitCode::from(error::EXIT_USAGE_OR_INPUT)
        );
        assert_eq!(unix_err.error_code(), "invalid_tls_config");
        #[cfg(feature = "tls")]
        assert!(matches!(
            unix_err,
            error::CliError::InvalidTlsFlags(error::TlsFlagError::UnixSocketUnsupported)
        ));
        #[cfg(not(feature = "tls"))]
        assert!(matches!(
            unix_err,
            error::CliError::Tls(tls::TlsError::FeatureDisabled)
        ));
    }

    #[test]
    fn tls_flags_parse_on_all_supported_subcommands() {
        let upstream = "postgres://postgres@localhost:5432/postgres";
        let argv_sets: &[&[&str]] = &[
            &[
                "pgsim",
                "doctor",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
            ],
            &[
                "pgsim",
                "proxy",
                "--upstream",
                upstream,
                "--upstream-tls",
                "verify_ca",
            ],
            &[
                "pgsim",
                "replay",
                "in.trace",
                "--upstream",
                upstream,
                "--upstream-tls",
                "verify_full",
            ],
            &[
                "pgsim",
                "sweep",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "shrink",
                "in.trace",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "explore",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "fuzz",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "verify",
                "./traces",
                "--upstream",
                upstream,
                "--upstream-tls",
                "require",
                "--",
                "true",
            ],
        ];

        for &argv in argv_sets {
            let cli = crate::Cli::try_parse_from(argv)
                .unwrap_or_else(|e| panic!("failed parsing {argv:?}: {e}"));
            match cli.command {
                crate::Command::Doctor(c) => {
                    assert_eq!(c.target.tls.upstream_tls, UpstreamTlsModeArg::Require);
                }
                crate::Command::Proxy(c) => {
                    assert_eq!(
                        c.server.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::VerifyCa
                    );
                }
                crate::Command::Replay(c) => {
                    assert_eq!(
                        c.server.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::VerifyFull
                    );
                }
                crate::Command::Sweep(c) => {
                    assert_eq!(
                        c.harness.base.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::Require
                    );
                }
                crate::Command::Shrink(c) => {
                    assert_eq!(
                        c.harness.base.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::Require
                    );
                }
                crate::Command::Explore(c) => {
                    assert_eq!(
                        c.harness.base.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::Require
                    );
                }
                crate::Command::Fuzz(c) => {
                    assert_eq!(
                        c.harness.base.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::Require
                    );
                }
                crate::Command::Verify(c) => {
                    assert_eq!(
                        c.base.proxy.target.tls.upstream_tls,
                        UpstreamTlsModeArg::Require
                    );
                }
                other => panic!("unexpected command variant: {other:?}"),
            }
        }
    }

    #[test]
    fn external_fault_flag_parses_and_resolves_inheritance() {
        let upstream = "postgres://postgres@127.0.0.1:1/postgres";
        let commands: &[&[&str]] = &[
            &[
                "pgsim",
                "proxy",
                "--upstream",
                upstream,
                "--external-fault",
                "1:0:timeout",
            ],
            &[
                "pgsim",
                "replay",
                "in.trace",
                "--upstream",
                upstream,
                "--external-fault",
                "w2:charge_stripe:1:ambiguous_outcome",
            ],
            &[
                "pgsim",
                "verify",
                "./traces",
                "--upstream",
                upstream,
                "--external-fault",
                "w1:0:unavailable",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "sweep",
                "--upstream",
                upstream,
                "--external-fault",
                "w1:0:timeout",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "shrink",
                "in.trace",
                "--upstream",
                upstream,
                "--external-fault",
                "w1:0:timeout",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "explore",
                "--upstream",
                upstream,
                "--external-fault",
                "w1:0:timeout",
                "--",
                "true",
            ],
            &[
                "pgsim",
                "fuzz",
                "--upstream",
                upstream,
                "--external-fault",
                "w1:0:timeout",
                "--",
                "true",
            ],
        ];

        for argv in commands {
            let parsed = crate::Cli::try_parse_from(*argv);
            assert!(parsed.is_ok(), "failed to parse {argv:?}: {parsed:?}");
        }

        let mut meta = trace::StepMetadata::new();
        meta.external = Some(trace::ExternalStepMeta::new(
            trace::EffectLabel::new("charge_stripe").unwrap(),
            Some(effect::ExternalFault::AmbiguousOutcome),
        ));
        let recorded = trace::Trace::new(
            ids::Seed(1),
            pgsim::core::policy::ExplorationMode::Scripted,
            vec![ids::WorkerId(1)],
            Vec::new(),
            vec![trace::TraceEvent::Step {
                step: ids::StepIndex(0),
                worker: ids::WorkerId(1),
                meta: Some(meta),
            }],
        )
        .unwrap();

        let inherited = resolve_external_fault_plan(&[], Some(&recorded)).unwrap();
        assert_eq!(inherited.scheduled().len(), 1);
        assert_eq!(
            inherited.scheduled()[0].fault,
            effect::ExternalFault::AmbiguousOutcome
        );

        let override_arg = ExternalFaultSpecArg::from_str("w1:0:timeout").unwrap();
        let overridden = resolve_external_fault_plan(&[override_arg], Some(&recorded)).unwrap();
        assert_eq!(overridden.scheduled().len(), 1);
        assert_eq!(
            overridden.scheduled()[0].fault,
            effect::ExternalFault::Timeout
        );
        assert!(overridden.scheduled()[0].label.is_none());
    }
}
