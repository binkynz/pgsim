//! Error types and exit-code mapping returned by `pgsim-cli` subcommands.

use std::{path::PathBuf, process::ExitCode};

use pgsim::core::error as core_error;
use pgsim_proxy::tls;
use thiserror::Error;

/// Exit code for domain failures (invariant violation, `diff` different, `shrink` not reproduced,
/// `doctor` unhealthy).
pub(crate) const EXIT_DOMAIN_FAILURE: u8 = 1;

/// Exit code for CLI usage errors, invalid flags, or malformed `.trace` input.
pub(crate) const EXIT_USAGE_OR_INPUT: u8 = 2;

/// Exit code for runtime/infrastructure errors (PG unreachable, proxy/RPC I/O, spawn failure,
/// strict replay divergence).
pub(crate) const EXIT_RUNTIME_ERROR: u8 = 3;

/// Exit code when terminated by `SIGINT`.
pub(crate) const EXIT_SIGINT: u8 = 130;

/// Exit code when terminated by `SIGTERM`.
pub(crate) const EXIT_SIGTERM: u8 = 143;

/// Termination signal observed by [`crate::harness::TerminationMonitor`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TerminationSignal {
    /// Interactive interrupt (`SIGINT`, exit code `130`).
    Sigint,
    /// Termination request (`SIGTERM`, exit code `143`).
    Sigterm,
}

impl TerminationSignal {
    /// Returns the POSIX signal exit code (`130` for `SIGINT`, `143` for `SIGTERM`).
    pub(crate) const fn exit_code(self) -> u8 {
        match self {
            Self::Sigint => EXIT_SIGINT,
            Self::Sigterm => EXIT_SIGTERM,
        }
    }
}

/// Invalid combination of CLI TLS flags or unsupported upstream endpoint for TLS.
#[derive(Debug, Error)]
pub(crate) enum TlsFlagError {
    /// `--client-tls-cert` was supplied without `--client-tls-key`.
    #[error("--client-tls-cert requires --client-tls-key")]
    MissingClientKey,
    /// `--client-tls-key` was supplied without `--client-tls-cert`.
    #[error("--client-tls-key requires --client-tls-cert")]
    MissingClientCert,
    /// `--upstream-ca-cert` was supplied with `--upstream-tls disabled`.
    #[error("--upstream-ca-cert cannot be used when --upstream-tls is disabled")]
    CaCertWithDisabled,
    /// `--upstream-ca-cert` was supplied with `--upstream-tls require`.
    #[error("--upstream-ca-cert cannot be used when --upstream-tls is require")]
    CaCertWithRequire,
    /// Upstream TLS was requested for a Unix-domain socket upstream endpoint.
    #[cfg(feature = "tls")]
    #[error("upstream TLS requires a TCP host (Unix socket URLs are not supported)")]
    UnixSocketUnsupported,
}

/// Top-level error returned by `pgsim` CLI subcommands.
#[derive(Debug, Error)]
pub(crate) enum CliError {
    /// Proxy, control connection, or RPC failure.
    #[error(transparent)]
    Proxy(#[from] pgsim_proxy::error::ProxyError),
    /// High-level simulation runner failure.
    #[error(transparent)]
    Sim(#[from] pgsim::error::SimError),
    /// Core scheduler, ID validation, or trace codec failure.
    #[error(transparent)]
    Core(#[from] core_error::CoreError),
    /// A `.trace` v1 file failed parsing or structural validation in an inspection command.
    #[error(transparent)]
    InvalidTraceInput(core_error::CoreError),
    /// Local stdout or non-path I/O failure.
    #[error(transparent)]
    Io(#[from] std::io::Error),
    /// Structured JSON serialization failure.
    #[error("JSON serialization error: {0}")]
    Json(#[from] serde_json::Error),
    /// Local file I/O failure with path context.
    #[error("I/O error on `{}`: {source}", path.display())]
    FileIo {
        /// Path of the file being read or written.
        path: PathBuf,
        /// Underlying operating system I/O error.
        #[source]
        source: std::io::Error,
    },
    /// A `--fault` argument could not be parsed.
    #[error("invalid fault spec `{raw}`: {reason}")]
    InvalidFaultSpec {
        /// Original CLI argument value.
        raw: String,
        /// Explanation of the parse failure.
        reason: String,
    },
    /// An `--external-fault` argument could not be parsed.
    #[error("invalid external fault spec `{raw}`: {reason}")]
    InvalidExternalFaultSpec {
        /// Original CLI argument value.
        raw: String,
        /// Explanation of the parse failure.
        reason: String,
    },
    /// A `--worker` argument could not be parsed.
    #[error("invalid worker id `{raw}`: expected non-negative integer or `w<id>`")]
    InvalidWorkerId {
        /// Original CLI argument value.
        raw: String,
    },
    /// TLS CLI flags were inconsistent or incompatible with the upstream endpoint.
    #[error("invalid TLS configuration: {0}")]
    InvalidTlsFlags(#[from] TlsFlagError),
    /// Parsing TLS certificates, keys, server names, native roots, or building TLS state failed.
    #[error("invalid TLS configuration: {0}")]
    Tls(#[source] tls::TlsError),
    /// A runner returned an unrecognized future outcome variant.
    #[error("unexpected {command} outcome variant")]
    UnexpectedOutcome {
        /// Subcommand label identifying the runner that produced the variant.
        command: &'static str,
    },
    /// An external harness command was empty.
    #[error("external harness command must not be empty")]
    EmptyCommand,
    /// Spawning or waiting on an external harness child process failed.
    #[error("failed to run external command `{program}`: {source}")]
    ChildProcess {
        /// Program name or path passed to spawn.
        program: String,
        /// Underlying operating system process error.
        #[source]
        source: std::io::Error,
    },
    /// Execution was interrupted by a termination signal (`SIGINT` or `SIGTERM`).
    #[error("interrupted by signal")]
    Interrupted {
        /// Signal that triggered shutdown.
        signal: TerminationSignal,
    },
}

impl CliError {
    /// Unwraps the underlying [`core_error::CoreError`] across `Core`, `InvalidTraceInput`,
    /// `Proxy`, and `Sim` variants so classification stays uniform.
    pub(crate) const fn as_core_error(&self) -> Option<&core_error::CoreError> {
        match self {
            Self::Core(err) | Self::InvalidTraceInput(err) => Some(err),
            Self::Proxy(pgsim_proxy::error::ProxyError::Core(err)) => Some(err),
            Self::Sim(err) => err.as_core_error(),
            _ => None,
        }
    }

    /// Maps this error to the canonical CLI exit code contract.
    pub(crate) fn exit_code(&self) -> ExitCode {
        let code = match self {
            Self::Interrupted { signal } => signal.exit_code(),
            Self::InvalidFaultSpec { .. }
            | Self::InvalidExternalFaultSpec { .. }
            | Self::InvalidWorkerId { .. }
            | Self::InvalidTlsFlags(_)
            | Self::Tls(_)
            | Self::EmptyCommand
            | Self::InvalidTraceInput(_) => EXIT_USAGE_OR_INPUT,
            Self::Sim(pgsim::error::SimError::TraceLoadFailed(load_err))
                if is_input_trace_load_error(load_err) =>
            {
                EXIT_USAGE_OR_INPUT
            }
            _ => match self.as_core_error() {
                Some(err) if is_input_core_error(err) => EXIT_USAGE_OR_INPUT,
                _ => EXIT_RUNTIME_ERROR,
            },
        };

        ExitCode::from(code)
    }

    /// Returns `true` when this error represents a choice or schedule replay divergence.
    pub(crate) const fn is_divergence(&self) -> bool {
        matches!(
            self.as_core_error(),
            Some(
                core_error::CoreError::ChoiceDiverged { .. }
                    | core_error::CoreError::ScheduleDiverged { .. }
            )
        )
    }

    /// Returns a stable `snake_case` error code string for JSON error envelopes.
    pub(crate) const fn error_code(&self) -> &'static str {
        if let Some(core_err) = self.as_core_error() {
            return core_error_code(core_err);
        }

        match self {
            Self::Interrupted { .. } => "interrupted",
            Self::InvalidFaultSpec { .. } => "invalid_fault_spec",
            Self::InvalidExternalFaultSpec { .. } => "invalid_external_fault_spec",
            Self::InvalidWorkerId { .. } => "invalid_worker_id",
            Self::InvalidTlsFlags(_) | Self::Tls(_) => "invalid_tls_config",
            Self::EmptyCommand => "empty_command",
            Self::Json(_) => "json_error",
            Self::FileIo { .. } => "file_io_error",
            Self::Io(_) => "io_error",
            Self::ChildProcess { .. } => "child_process_error",
            Self::UnexpectedOutcome { .. } => "unexpected_outcome",
            Self::Proxy(_) => "proxy_error",
            Self::Sim(err) => sim_error_code(err),
            Self::Core(err) | Self::InvalidTraceInput(err) => core_error_code(err),
        }
    }
}

const fn sim_error_code(err: &pgsim::error::SimError) -> &'static str {
    match err {
        pgsim::error::SimError::TraceLoadFailed(load_err) => trace_load_error_code(load_err),
        _ => "sim_error",
    }
}

const fn trace_load_error_code(err: &pgsim::error::TraceSuiteLoadError) -> &'static str {
    match err {
        pgsim::error::TraceSuiteLoadError::EmptyDir { .. } => "empty_trace_suite",
        pgsim::error::TraceSuiteLoadError::DirIo { .. } => "invalid_trace_dir",
        pgsim::error::TraceSuiteLoadError::NonUtf8FileName { .. } => "non_utf8_trace_filename",
        pgsim::error::TraceSuiteLoadError::FileIo { .. } => "unreadable_trace_file",
        pgsim::error::TraceSuiteLoadError::InvalidTrace { source, .. } => core_error_code(source),
        _ => "sim_error",
    }
}

const fn is_input_trace_load_error(err: &pgsim::error::TraceSuiteLoadError) -> bool {
    matches!(
        err,
        pgsim::error::TraceSuiteLoadError::EmptyDir { .. }
            | pgsim::error::TraceSuiteLoadError::DirIo { .. }
            | pgsim::error::TraceSuiteLoadError::NonUtf8FileName { .. }
            | pgsim::error::TraceSuiteLoadError::FileIo { .. }
            | pgsim::error::TraceSuiteLoadError::InvalidTrace { .. }
    )
}

const fn core_error_code(err: &core_error::CoreError) -> &'static str {
    match err {
        core_error::CoreError::ScheduleDiverged { .. } => "schedule_diverged",
        core_error::CoreError::ChoiceDiverged { .. } => "choice_diverged",
        core_error::CoreError::TraceCodec(_) => "invalid_trace",
        core_error::CoreError::UnsupportedTraceVersion { .. } => "unsupported_trace_version",
        core_error::CoreError::InvalidTimestamp { .. } => "invalid_timestamp",
        core_error::CoreError::ClockDeltaOverflow => "clock_delta_overflow",
        core_error::CoreError::ClockOverflow => "clock_overflow",
        core_error::CoreError::ClockNotVirtual => "clock_not_virtual",
        _ => "core_error",
    }
}

const fn is_input_core_error(err: &core_error::CoreError) -> bool {
    matches!(
        err,
        core_error::CoreError::TraceCodec(_)
            | core_error::CoreError::UnsupportedTraceVersion { .. }
            | core_error::CoreError::UnknownWorker(_)
            | core_error::CoreError::DuplicateWorker(_)
            | core_error::CoreError::InvalidFaultKind { .. }
            | core_error::CoreError::InvalidIsolationLevel { .. }
            | core_error::CoreError::InvalidScheduledFault { .. }
            | core_error::CoreError::InvalidSqlFingerprint { .. }
            | core_error::CoreError::InvalidCheckpointLabel { .. }
            | core_error::CoreError::InvalidEffectLabel { .. }
            | core_error::CoreError::InvalidExternalFault { .. }
            | core_error::CoreError::InvalidExternalFaultSpec { .. }
            | core_error::CoreError::InvalidYieldBudget { .. }
            | core_error::CoreError::InvalidYieldBudgetParse { .. }
            | core_error::CoreError::InvalidEstimatedSteps { .. }
            | core_error::CoreError::InvalidTimestamp { .. }
            | core_error::CoreError::ClockDeltaOverflow
    )
}

impl From<pgsim::explore::ExploreError<Self>> for CliError {
    fn from(err: pgsim::explore::ExploreError<Self>) -> Self {
        match err {
            pgsim::explore::ExploreError::ScheduleDiverged { expected } => {
                Self::Core(core_error::CoreError::ScheduleDiverged { expected })
            }
            pgsim::explore::ExploreError::ChoiceDiverged(core_err) => Self::Core(core_err),
            pgsim::explore::ExploreError::Run(cli_err) => cli_err,
            _ => Self::UnexpectedOutcome { command: "explore" },
        }
    }
}

impl From<pgsim::error::ShrinkError<Self>> for CliError {
    fn from(err: pgsim::error::ShrinkError<Self>) -> Self {
        match err {
            pgsim::error::ShrinkError::Eval(cli_err) => cli_err,
            pgsim::error::ShrinkError::UnexpectedShrinkStep => {
                Self::UnexpectedOutcome { command: "shrink" }
            }
            _ => Self::UnexpectedOutcome { command: "shrink" },
        }
    }
}
