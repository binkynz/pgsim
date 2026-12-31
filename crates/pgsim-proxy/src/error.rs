//! Focused error type for the `pgsim-proxy` Tokio I/O shell.

use std::{fmt, sync::Arc, time::Duration};

use pgsim_core::ids;
use pgwire_core::cancel;
use thiserror::Error;

/// Distinguishes Control RPC request vs response NDJSON lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RpcLineKind {
    /// Incoming client request line.
    Request,
    /// Outgoing server response line.
    Response,
}

impl RpcLineKind {
    /// Returns the human-readable line label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "request",
            Self::Response => "response",
        }
    }

    /// Returns the corresponding read-timeout operation kind.
    #[must_use]
    pub const fn read_timeout_op(self) -> RpcTimeoutOp {
        match self {
            Self::Request => RpcTimeoutOp::RequestRead,
            Self::Response => RpcTimeoutOp::ResponseRead,
        }
    }
}

impl fmt::Display for RpcLineKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Control RPC I/O operation that exceeded the per-message deadline.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum RpcTimeoutOp {
    /// Reading a request line on the server.
    RequestRead,
    /// Reading a response line on the client.
    ResponseRead,
    /// Writing an encoded NDJSON line.
    Write,
    /// Flushing the RPC socket writer.
    Flush,
}

impl fmt::Display for RpcTimeoutOp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::RequestRead => "request read",
            Self::ResponseRead => "response read",
            Self::Write => "write",
            Self::Flush => "flush",
        };

        f.write_str(label)
    }
}

/// Category of PostgreSQL lock decoded from `pg_locks`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LockKind {
    /// Relation-level lock (`locktype = 'relation'`).
    Relation,
    /// Advisory lock (`locktype = 'advisory'`).
    Advisory,
}

impl fmt::Display for LockKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Relation => "relation",
            Self::Advisory => "advisory",
        };

        f.write_str(label)
    }
}

/// Managed listener task hosted by [`crate::runtime::ProxyRuntime`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ListenerKind {
    /// PostgreSQL wire proxy listener.
    Proxy,
    /// NDJSON Control RPC listener.
    Rpc,
}

impl fmt::Display for ListenerKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::Proxy => "proxy listener",
            Self::Rpc => "RPC listener",
        };

        f.write_str(label)
    }
}

/// Proxy-side handshake, TLS upgrade, or authentication invariant violation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum HandshakeViolation {
    /// Unexpected handshake step outcome for a startup packet.
    UnexpectedStartupStep,
    /// TLS upgrade requested without a terminating server TLS configuration.
    UpgradeTls,
    /// Client pipelined bytes prior to completing the TLS upgrade.
    PipelinedBytesBeforeTls,
    /// Attempted nested TLS upgrade on an already-upgraded client stream.
    NestedTlsUpgrade,
    /// Upstream sent unexpected bytes prior to completing the TLS upgrade.
    UnexpectedUpstreamBytesBeforeTls,
    /// Attempted nested TLS upgrade on an already-upgraded upstream stream.
    NestedUpstreamTlsUpgrade,
    /// Unexpected backend authentication step outcome variant.
    AuthStepOutcome,
    /// Unexpected frontend authentication step outcome variant.
    AuthFrontendStepOutcome,
}

impl fmt::Display for HandshakeViolation {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let label = match self {
            Self::UnexpectedStartupStep => "unexpected handshake step for startup packet",
            Self::UpgradeTls => "TLS upgrade requested without terminating server TLS config",
            Self::PipelinedBytesBeforeTls => "client pipelined bytes before TLS upgrade",
            Self::NestedTlsUpgrade => "nested TLS upgrade on client stream",
            Self::UnexpectedUpstreamBytesBeforeTls => {
                "unexpected upstream bytes before TLS upgrade"
            }
            Self::NestedUpstreamTlsUpgrade => "nested TLS upgrade on upstream stream",
            Self::AuthStepOutcome => "unexpected backend authentication step outcome",
            Self::AuthFrontendStepOutcome => "unexpected frontend authentication step outcome",
        };

        f.write_str(label)
    }
}

/// Focused error type for Control RPC NDJSON framing, timeouts, version negotiation, and JSON
/// codec failures.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum RpcError {
    /// Attempted to send on a client whose connection has already been closed or poisoned.
    #[error("control RPC client is closed")]
    ClientClosed,
    /// An NDJSON request or response line exceeded [`crate::rpc::MAX_RPC_LINE_BYTES`].
    #[error("{kind} line exceeds {limit} bytes")]
    LineTooLong {
        /// Whether the oversized line was a request or response.
        kind: RpcLineKind,
        /// Configured byte limit.
        limit: usize,
    },
    /// An NDJSON request or response line contained invalid UTF-8.
    #[error("invalid UTF-8 {kind} line: {source}")]
    InvalidUtf8 {
        /// Whether the malformed line was a request or response.
        kind: RpcLineKind,
        /// Underlying UTF-8 decoding error.
        #[source]
        source: std::string::FromUtf8Error,
    },
    /// An RPC read, write, or flush operation exceeded the per-message timeout.
    #[error("control RPC {op} timed out")]
    Timeout {
        /// Timed-out RPC I/O operation.
        op: RpcTimeoutOp,
    },
    /// Client requested a Control RPC protocol version unsupported by this proxy.
    #[error("unsupported control RPC protocol_version {got} (expected {expected})")]
    UnsupportedVersion {
        /// Protocol version supplied by the client.
        got: u32,
        /// Protocol version supported by this proxy.
        expected: u32,
    },
    /// Serializing or deserializing a Control RPC JSON message failed.
    #[error("control RPC JSON codec error: {0}")]
    Codec(#[from] serde_json::Error),
    /// Server returned an unexpected response variant for an RPC request.
    #[error("unexpected control RPC response (expected {expected}, got {got})")]
    UnexpectedResponse {
        /// Expected response tag.
        expected: &'static str,
        /// Actual response representation.
        got: String,
    },
    /// Server returned an error response payload for an RPC request.
    #[error("control RPC error: {message}")]
    Server {
        /// Error message reported by the Control RPC server.
        message: String,
    },
}

impl RpcError {
    /// Clones this error when its payload is cloneable, returning `None` for non-cloneable codec
    /// errors so callers can retain the outer `Arc`.
    #[must_use]
    pub(crate) fn clone_fatal(&self) -> Option<Self> {
        Some(match self {
            Self::ClientClosed => Self::ClientClosed,
            Self::LineTooLong { kind, limit } => Self::LineTooLong {
                kind: *kind,
                limit: *limit,
            },
            Self::InvalidUtf8 { kind, source } => Self::InvalidUtf8 {
                kind: *kind,
                source: source.clone(),
            },
            Self::Timeout { op } => Self::Timeout { op: *op },
            Self::UnsupportedVersion { got, expected } => Self::UnsupportedVersion {
                got: *got,
                expected: *expected,
            },
            Self::Codec(_) => return None,
            Self::UnexpectedResponse { expected, got } => Self::UnexpectedResponse {
                expected,
                got: got.clone(),
            },
            Self::Server { message } => Self::Server {
                message: message.clone(),
            },
        })
    }
}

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
    /// Proxy-side handshake, TLS upgrade, or authentication invariant violation.
    #[error("handshake protocol violation: {0}")]
    HandshakeViolation(HandshakeViolation),
    /// TLS configuration or handshake failed.
    #[error(transparent)]
    Tls(#[from] crate::tls::TlsError),
    /// Upstream PostgreSQL refused TLS negotiation (`b'N'`) when upstream TLS was required.
    #[error("upstream PostgreSQL server refused TLS negotiation")]
    UpstreamTlsRefused,
    /// Client selected `SCRAM-SHA-256-PLUS` while client TLS termination is active.
    #[error(
        "SCRAM-SHA-256-PLUS channel binding is unsupported when client TLS termination is active"
    )]
    ChannelBindingUnsupported,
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
    /// Control RPC framing, timeout, version, or JSON codec failure.
    #[error(transparent)]
    Rpc(#[from] RpcError),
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
        /// Listener that exited unexpectedly.
        listener: ListenerKind,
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
        kind: LockKind,
        /// Raw `pg_locks.mode` value.
        mode: String,
    },
    /// A managed connection command referenced a closed or unknown connection slot.
    #[error("connection session closed: {detail}")]
    SessionClosed {
        /// Static description of the session boundary failure.
        detail: &'static str,
    },
    /// Auto-assign attribution exhausted all available `u32` worker identifiers.
    #[error("auto-assign worker ID space exhausted starting from {first_worker}")]
    WorkerIdExhausted {
        /// Configured starting worker ID for auto-assignment.
        first_worker: ids::WorkerId,
    },
    /// Proxy connection identifier space exhausted `u64::MAX`.
    #[error("connection ID space exhausted")]
    ConnectionIdExhausted,
    /// A dynamic connection attempted to rebind while still holding an active step token.
    #[error("cannot rebind connection {conn} while it holds an active step token")]
    RebindWhileActive {
        /// Connection attempting the unsafe rebind.
        conn: ids::ConnectionId,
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
            Self::EarlyListenerExit { listener } => Self::EarlyListenerExit {
                listener: *listener,
            },
            Self::MissingRpcListener => Self::MissingRpcListener,
            Self::TeardownTimeout { pid, timeout } => Self::TeardownTimeout {
                pid: *pid,
                timeout: *timeout,
            },
            Self::InvalidUpstreamUrl { url, reason } => Self::InvalidUpstreamUrl {
                url: url.clone(),
                reason,
            },
            Self::Rpc(rpc) => rpc
                .clone_fatal()
                .map_or_else(|| Self::Shared(Arc::clone(fatal)), Self::Rpc),
            Self::UnsupportedLockType { locktype } => Self::UnsupportedLockType {
                locktype: locktype.clone(),
            },
            Self::InvalidLockRow { detail } => Self::InvalidLockRow { detail },
            Self::InvalidLockMode { kind, mode } => Self::InvalidLockMode {
                kind: *kind,
                mode: mode.clone(),
            },
            Self::SessionClosed { detail } => Self::SessionClosed { detail },
            Self::WorkerIdExhausted { first_worker } => Self::WorkerIdExhausted {
                first_worker: *first_worker,
            },
            Self::ConnectionIdExhausted => Self::ConnectionIdExhausted,
            Self::RebindWhileActive { conn } => Self::RebindWhileActive { conn: *conn },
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
            Self::DrainPollFailed {
                worker,
                pid,
                source,
            } => Self::DrainPollFailed {
                worker: *worker,
                pid: *pid,
                source: Arc::clone(source),
            },
            Self::UpstreamTlsRefused => Self::UpstreamTlsRefused,
            Self::ChannelBindingUnsupported => Self::ChannelBindingUnsupported,
            Self::HandshakeViolation(v) => Self::HandshakeViolation(*v),
            Self::Io(_) | Self::Postgres(_) | Self::Wire(_) | Self::Tls(_) | Self::TaskJoin(_) => {
                Self::Shared(Arc::clone(fatal))
            }
        }
    }

    /// Returns `true` if this error represents a fatal teardown or drain-poll failure, unwrapping
    /// any [`Self::Shared`] wrapper.
    #[must_use]
    pub fn is_fatal_teardown(&self) -> bool {
        match self {
            Self::TeardownTimeout { .. } | Self::DrainPollFailed { .. } => true,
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
