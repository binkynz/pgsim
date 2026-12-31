//! Proxy configuration types, named protocol timing constants, upstream endpoint re-exports, and
//! credential redaction re-exports.

use std::{net::SocketAddr, time::Duration};

use pgsim_core::{clock, fault, ids};
use pgwire_core::limits;

use crate::tls;

mod endpoint;
mod redact;

pub use self::{
    endpoint::{PgScheme, UpstreamEndpoint, UpstreamTarget},
    redact::redact_text_credentials,
};

/// Default PostgreSQL `deadlock_timeout` safety fallback recommended for test servers.
///
/// Cycle detection runs inside `pgsim` before this threshold; avoiding `1ms` prevents
/// `LockManager` LWLock storms during benign scheduled pauses.
pub const DEFAULT_DEADLOCK_FALLBACK: Duration = Duration::from_millis(30);

/// Lower bound of the recommended PostgreSQL `deadlock_timeout` range in milliseconds.
pub const RECOMMENDED_DEADLOCK_TIMEOUT_MIN_MS: u64 = 20;

/// Upper bound of the recommended PostgreSQL `deadlock_timeout` range in milliseconds.
pub const RECOMMENDED_DEADLOCK_TIMEOUT_MAX_MS: u64 = 50;

/// Default maximum wait for a terminated backend PID to leave `pg_stat_activity`.
pub const DEFAULT_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Default interval between lock-graph polls for blocked backends.
pub const DEFAULT_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(2);

/// Default interval between `pg_stat_activity` polls during backend teardown barriers.
pub const DEFAULT_TEARDOWN_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Default delay before querying `pg_blocking_pids()` for an in-flight unit awaiting completion.
pub const DEFAULT_WAIT_OBSERVATION_DELAY: Duration = Duration::from_millis(5);

/// Default grace period waiting for a forced-prefix or strict scripted worker to arrive.
pub const DEFAULT_PREFIX_ARRIVAL_TIMEOUT: Duration = Duration::from_millis(500);

/// Default grace period waiting for other registered, non-parked workers to arrive before
/// dispatching a non-strict step in [`LockObservationMode::WaitAndRelationLocks`] mode.
pub const DEFAULT_STEP_ARRIVAL_TIMEOUT: Duration = Duration::from_millis(100);

/// Canonical `application_name` assigned to the out-of-band control connection.
pub const CONTROL_APPLICATION_NAME: &str = "pgsim-control";

/// Session `search_path` override routing `NOW()` and `clock_timestamp()` to `pgsim_clock`.
///
/// Note: SQL-standard `CURRENT_TIMESTAMP` binds directly to `pg_catalog.now()` inside
/// PostgreSQL's grammar and is not affected by `search_path`.
pub const VIRTUAL_CLOCK_SEARCH_PATH_SQL: &str =
    "SET search_path = pgsim_clock, \"$user\", public, pg_catalog;";

/// Default PostgreSQL TCP port used when an upstream URL omits an explicit port.
pub const DEFAULT_POSTGRES_PORT: u16 = 5432;

/// Controls whether `pgsim-proxy` queries `pg_locks` for relation- and advisory-lock DPOR
/// footprints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[non_exhaustive]
pub enum LockObservationMode {
    /// Query only `pg_blocking_pids()` for wait/deadlock detection (zero `pg_locks` overhead).
    #[default]
    WaitOnly,
    /// Query `pg_blocking_pids()` for waits and `pg_locks` for DPOR relation- and advisory-lock
    /// footprints.
    ///
    /// Because `pg_locks` keys relation entries by `pg_class.oid`, reset SQL run between DPOR
    /// executions must preserve relation OIDs (for example, `TRUNCATE` rather than
    /// `DROP` + `CREATE`).
    WaitAndRelationLocks,
}

/// Polling intervals, teardown deadlines, and arrival grace timers for `pgsim-proxy`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProxyTimings {
    /// Maximum wait for backend disappearance after disconnect or injected RST.
    pub teardown_timeout: Duration,
    /// Interval between polls for lock release or blocker updates.
    pub lock_poll_interval: Duration,
    /// Interval between `pg_stat_activity` checks during teardown.
    pub teardown_poll_interval: Duration,
    /// Delay before probing `pg_blocking_pids()` for an in-flight unit.
    pub wait_observation_delay: Duration,
    /// Grace period waiting for an expected forced-prefix or strict scripted worker to arrive
    /// before invoking the scheduling policy and emitting `ScheduleDiverged`.
    pub prefix_arrival_timeout: Duration,
    /// Grace period waiting for other registered, non-parked workers to enqueue a step request
    /// before dispatching a non-strict step in [`LockObservationMode::WaitAndRelationLocks`] mode.
    pub step_arrival_timeout: Duration,
}

impl ProxyTimings {
    /// Constructs a [`ProxyTimings`] populated with crate default durations.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            teardown_timeout: DEFAULT_TEARDOWN_TIMEOUT,
            lock_poll_interval: DEFAULT_LOCK_POLL_INTERVAL,
            teardown_poll_interval: DEFAULT_TEARDOWN_POLL_INTERVAL,
            wait_observation_delay: DEFAULT_WAIT_OBSERVATION_DELAY,
            prefix_arrival_timeout: DEFAULT_PREFIX_ARRIVAL_TIMEOUT,
            step_arrival_timeout: DEFAULT_STEP_ARRIVAL_TIMEOUT,
        }
    }
}

impl Default for ProxyTimings {
    fn default() -> Self {
        Self::new()
    }
}

/// Controls worker lifecycle when an auto-assigned worker's last live connection closes cleanly.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DisconnectPolicy {
    /// Mark the worker done when its last live connection closes cleanly so sibling workers do
    /// not hang.
    #[default]
    MarkDone,
    /// Leave the worker registered (caller manages lifecycle or reconnects).
    KeepRegistered,
}

/// Configuration for deterministic worker ID minting in [`AttributionMode::AutoAssign`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct AutoAssignConfig {
    /// First [`ids::WorkerId`] candidate assigned to non-`pgsim:` connections.
    pub first_worker: ids::WorkerId,
    /// Lifecycle action taken when an auto-assigned worker's last live connection closes.
    pub on_disconnect: DisconnectPolicy,
}

impl Default for AutoAssignConfig {
    fn default() -> Self {
        Self::new(ids::WorkerId(1), DisconnectPolicy::MarkDone)
    }
}

impl AutoAssignConfig {
    /// Constructs an [`AutoAssignConfig`] starting at `first_worker` with `on_disconnect`.
    #[must_use]
    pub const fn new(first_worker: ids::WorkerId, on_disconnect: DisconnectPolicy) -> Self {
        Self {
            first_worker,
            on_disconnect,
        }
    }

    /// Overrides the first candidate [`ids::WorkerId`] assigned to auto-assigned connections.
    #[must_use]
    pub const fn with_first_worker(mut self, first_worker: ids::WorkerId) -> Self {
        self.first_worker = first_worker;
        self
    }

    /// Overrides the disconnect policy applied when an auto-assigned worker disconnects.
    #[must_use]
    pub const fn with_on_disconnect(mut self, on_disconnect: DisconnectPolicy) -> Self {
        self.on_disconnect = on_disconnect;
        self
    }
}

/// Controls how `pgsim-proxy` attributes accepted client connections to logical workers.
///
/// Connections presenting startup `application_name=pgsim-control` always pass through unmanaged
/// in every mode.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AttributionMode {
    /// Only connections presenting startup `application_name=pgsim:<id>` are managed; all
    /// others pass through unmanaged.
    #[default]
    Explicit,
    /// Connections without `pgsim:<id>` attach unbound and dynamically bind or unbind whenever
    /// PostgreSQL emits `ParameterStatus` for `application_name`.
    ///
    /// Connections presenting startup `application_name=pgsim:<id>` start bound to that worker
    /// and may also dynamically rebind or unbind on subsequent `ParameterStatus` updates.
    DynamicSession,
    /// Connections without `pgsim:<id>` deterministically receive a minted [`ids::WorkerId`]
    /// on authentication and follow [`AutoAssignConfig::on_disconnect`].
    ///
    /// Connections presenting startup `application_name=pgsim:<id>` retain their explicit
    /// [`ids::WorkerId`].
    AutoAssign(AutoAssignConfig),
}

/// Configuration for launching a `pgsim-proxy` listener.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProxyConfig {
    /// Local address on which the proxy accepts worker connections.
    pub listen_addr: SocketAddr,
    /// Parsed upstream PostgreSQL server endpoint (local `trust` or cleartext recommended).
    pub upstream: UpstreamEndpoint,
    /// Wire framing limits enforced on every proxied connection.
    pub frame_limits: limits::FrameLimits,
    /// Polling intervals, teardown deadlines, and arrival grace timers.
    pub timings: ProxyTimings,
    /// Transaction isolation level used by fault gating policies.
    pub isolation_level: fault::IsolationLevel,
    /// Whether `pg_locks` relation locks are queried for DPOR independence metadata.
    pub lock_observation: LockObservationMode,
    /// How accepted client connections are attributed to logical simulation workers.
    pub attribution: AttributionMode,
    /// Whether SQL time functions use wall-clock time or a deterministic virtual clock.
    pub clock: clock::ClockPolicy,
    /// Upstream and client TLS policy for proxied and control connections.
    pub tls: tls::TlsPolicy,
}

impl ProxyConfig {
    /// Constructs a [`ProxyConfig`] with crate defaults for limits, timings, and attribution.
    #[must_use]
    pub fn new(listen_addr: SocketAddr, upstream: UpstreamEndpoint) -> Self {
        Self {
            listen_addr,
            upstream,
            frame_limits: limits::FrameLimits::default(),
            timings: ProxyTimings::default(),
            isolation_level: fault::IsolationLevel::ReadCommitted,
            lock_observation: LockObservationMode::WaitOnly,
            attribution: AttributionMode::default(),
            clock: clock::ClockPolicy::WallClock,
            tls: tls::TlsPolicy::default(),
        }
    }
}
