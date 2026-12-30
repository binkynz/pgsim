//! Focused error type for the `pgsim-proxy` Tokio I/O shell.

use std::{sync::Arc, time::Duration};

use pgsim_core::ids;
use pgwire_core::cancel;
use thiserror::Error;

/// Errors returned by `pgsim-proxy` operations.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ProxyError {
    /// A socket or listener I/O operation failed.
    #[error("proxy I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// The control connection to PostgreSQL failed.
    #[error("control connection error: {0}")]
    Postgres(#[from] tokio_postgres::Error),
    /// Wire framing or protocol validation failed.
    #[error(transparent)]
    Wire(#[from] pgwire_core::error::WireError),
    /// Scheduler or trace core error.
    #[error(transparent)]
    Core(#[from] pgsim_core::error::CoreError),
    /// Shared fatal error broadcast from the simulation broker to multiple waiters.
    #[error(transparent)]
    Shared(Arc<ProxyError>),
    /// The upstream PostgreSQL URL could not be parsed.
    #[error("invalid upstream URL `{url}`: {reason}")]
    InvalidUpstreamUrl {
        /// Raw URL string supplied by the caller.
        url: String,
        /// Static explanation of the parse error.
        reason: &'static str,
    },
    /// Control RPC framing or JSON codec failure.
    #[error("control RPC error: {0}")]
    RpcProtocol(String),
    /// The broker event loop closed before processing a request.
    #[error("simulation broker closed")]
    BrokerClosed,
    /// Graceful runtime shutdown did not complete within the configured deadline.
    #[error("proxy runtime shutdown timed out after {timeout:?}")]
    ShutdownTimeout {
        /// Configured shutdown deadline.
        timeout: Duration,
    },
    /// A listener task exited cleanly before shutdown was requested.
    #[error("{listener} exited before shutdown")]
    EarlyListenerExit {
        /// Human-readable listener label.
        listener: &'static str,
    },
    /// Control RPC listener was requested but absent after startup.
    #[error("RPC listener missing after startup")]
    MissingRpcListener,
    /// Backend process did not exit `pg_stat_activity` within the configured teardown timeout.
    #[error("backend pid {pid} did not terminate within {timeout:?}")]
    TeardownTimeout {
        /// PostgreSQL backend process ID.
        pid: cancel::BackendPid,
        /// Configured deadline.
        timeout: Duration,
    },
    /// Backend teardown failed before the old backend exited `pg_stat_activity`.
    #[error("backend teardown failed: {detail}")]
    TeardownFailed {
        /// Diagnostic failure description.
        detail: String,
        /// Underlying teardown error, when available.
        #[source]
        source: Option<Arc<ProxyError>>,
    },
    /// Querying `pg_blocking_pids()` during cascade-drain polling failed.
    #[error("drain poll failed for worker {worker} (pid {pid}): {source}")]
    DrainPollFailed {
        /// Blocked worker being drained.
        worker: ids::WorkerId,
        /// Backend PID queried during drain.
        pid: cancel::BackendPid,
        /// Underlying control-plane error.
        #[source]
        source: Arc<ProxyError>,
    },
    /// PostgreSQL reported a lock type unsupported for precise DPOR footprints.
    #[error("unsupported PostgreSQL locktype `{locktype}`")]
    UnsupportedLockType {
        /// Value of `pg_locks.locktype`.
        locktype: String,
    },
    /// A row returned by `pg_locks` was missing required columns or had out-of-range values.
    #[error("invalid pg_locks row: {detail}")]
    InvalidLockRow {
        /// Static description of the invalid row field.
        detail: &'static str,
    },
    /// PostgreSQL reported an unknown or unexpected `pg_locks.mode` string.
    #[error("unexpected PostgreSQL {kind} lock mode `{mode}`")]
    InvalidLockMode {
        /// Lock category (`relation` or `advisory`).
        kind: &'static str,
        /// Raw `pg_locks.mode` value.
        mode: String,
    },
    /// A managed connection command referenced a closed or unknown connection slot.
    #[error("connection session closed: {detail}")]
    SessionClosed {
        /// Static description of the session boundary failure.
        detail: &'static str,
    },
    /// A fault injector returned an action incompatible with the current wire site.
    #[error("unexpected fault action `{action}` at {site}")]
    UnexpectedFaultAction {
        /// Site where the fault action was evaluated.
        site: &'static str,
        /// Debug representation of the unexpected action.
        action: String,
    },
    /// The coordinator or scheduler returned a state or decision unhandled by the broker.
    #[error("unhandled scheduler state `{state}` in {context}")]
    UnhandledSchedulerState {
        /// Broker handler context.
        context: &'static str,
        /// Debug representation of the unhandled state or decision.
        state: String,
    },
    /// A peer closed its socket mid-frame.
    #[error("unexpected EOF while reading {0}")]
    UnexpectedEof(&'static str),
    /// The control connection preflight check failed.
    #[error("control doctor preflight failed: {0}")]
    DoctorFailed(String),
    /// A worker connection or runtime task failed to join.
    #[error("proxy task join failed: {0}")]
    TaskJoin(#[source] tokio::task::JoinError),
}

impl ProxyError {
    /// Clones a shared fatal broker error for broadcasting to waiters and post-fatal callers while
    /// preserving exact error variants where cloneable and retaining the `Arc` source otherwise.
    #[must_use]
    pub fn clone_fatal(fatal: &Arc<Self>) -> Self {
        match fatal.as_ref() {
            Self::Core(err) => Self::Core(err.clone()),
            Self::BrokerClosed => Self::BrokerClosed,
            Self::ShutdownTimeout { timeout } => Self::ShutdownTimeout { timeout: *timeout },
            Self::EarlyListenerExit { listener } => Self::EarlyListenerExit { listener },
            Self::MissingRpcListener => Self::MissingRpcListener,
            Self::TeardownTimeout { pid, timeout } => Self::TeardownTimeout {
                pid: *pid,
                timeout: *timeout,
            },
            Self::InvalidUpstreamUrl { url, reason } => Self::InvalidUpstreamUrl {
                url: url.clone(),
                reason,
            },
            Self::RpcProtocol(msg) => Self::RpcProtocol(msg.clone()),
            Self::UnsupportedLockType { locktype } => Self::UnsupportedLockType {
                locktype: locktype.clone(),
            },
            Self::InvalidLockRow { detail } => Self::InvalidLockRow { detail },
            Self::InvalidLockMode { kind, mode } => Self::InvalidLockMode {
                kind,
                mode: mode.clone(),
            },
            Self::SessionClosed { detail } => Self::SessionClosed { detail },
            Self::UnexpectedFaultAction { site, action } => Self::UnexpectedFaultAction {
                site,
                action: action.clone(),
            },
            Self::UnhandledSchedulerState { context, state } => Self::UnhandledSchedulerState {
                context,
                state: state.clone(),
            },
            Self::UnexpectedEof(what) => Self::UnexpectedEof(what),
            Self::DoctorFailed(msg) => Self::DoctorFailed(msg.clone()),
            Self::Shared(inner) => Self::Shared(Arc::clone(inner)),
            Self::TeardownFailed { detail, source } => Self::TeardownFailed {
                detail: detail.clone(),
                source: source.as_ref().map(Arc::clone),
            },
            Self::DrainPollFailed {
                worker,
                pid,
                source,
            } => Self::DrainPollFailed {
                worker: *worker,
                pid: *pid,
                source: Arc::clone(source),
            },
            Self::Io(_) | Self::Postgres(_) | Self::Wire(_) | Self::TaskJoin(_) => {
                Self::Shared(Arc::clone(fatal))
            }
        }
    }

    /// Returns `true` if this error represents a fatal teardown or drain-poll failure, unwrapping
    /// any [`Self::Shared`] wrapper.
    #[must_use]
    pub fn is_fatal_teardown(&self) -> bool {
        match self {
            Self::TeardownTimeout { .. }
            | Self::TeardownFailed { .. }
            | Self::DrainPollFailed { .. } => true,
            Self::Shared(inner) => inner.is_fatal_teardown(),
            _ => false,
        }
    }

    /// Unwraps an `Arc<ProxyError>` when this is the sole remaining owner, otherwise returns a
    /// variant-preserving clone via [`Self::clone_fatal`].
    #[must_use]
    pub fn unwrap_or_clone_fatal(fatal: Arc<Self>) -> Self {
        match Arc::try_unwrap(fatal) {
            Ok(owned) => owned,
            Err(shared) => Self::clone_fatal(&shared),
        }
    }
}
