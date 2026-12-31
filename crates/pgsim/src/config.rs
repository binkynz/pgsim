//! Simulation configuration composing [`pgsim_proxy::config::ProxyConfig`] with seed,
//! exploration mode, isolation override, and reset SQL parameters.

use std::{
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use pgsim_core::{clock, effect, fault, ids, policy};
use pgsim_proxy::{config as proxy_config, tls};
use pgwire_core::limits;

/// Configuration for running a deterministic multi-worker simulation against PostgreSQL.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct SimConfig {
    /// Underlying proxy listener, upstream endpoint, wire limits, timing, and lock observation
    /// configuration.
    pub proxy: proxy_config::ProxyConfig,
    /// Deterministic seed recorded in the output trace and used by default `Pct` scheduling.
    pub seed: ids::Seed,
    /// Exploration mode recorded in the output trace.
    pub mode: policy::ExplorationMode,
    /// Optional explicit isolation level override replacing the server default from `doctor()`.
    pub isolation_override: Option<fault::IsolationLevel>,
    /// Optional SQL statements executed on the control connection before workers start.
    pub reset_sql: Option<String>,
    /// Scheduled external side-effect faults evaluated at `WorkerHandle::external_step`.
    pub external_faults: effect::ExternalFaultPlan,
}

impl SimConfig {
    /// Constructs a [`SimConfig`] targeting `upstream` with crate defaults.
    #[must_use]
    pub fn new(upstream: proxy_config::UpstreamEndpoint) -> Self {
        let listen_addr = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));

        Self {
            proxy: proxy_config::ProxyConfig::new(listen_addr, upstream),
            seed: ids::Seed(0),
            mode: policy::ExplorationMode::Pct,
            isolation_override: None,
            reset_sql: None,
            external_faults: effect::ExternalFaultPlan::empty(),
        }
    }

    /// Parses `upstream_url` and constructs a [`SimConfig`] with crate defaults.
    ///
    /// # Errors
    ///
    /// Returns [`pgsim_proxy::error::ProxyError::InvalidUpstreamUrl`] if `upstream_url` is invalid.
    pub fn try_new(upstream_url: &str) -> Result<Self, pgsim_proxy::error::ProxyError> {
        let upstream = proxy_config::UpstreamEndpoint::parse(upstream_url)?;

        Ok(Self::new(upstream))
    }

    /// Overrides the local address on which the proxy binds.
    #[must_use]
    pub const fn with_listen_addr(mut self, addr: SocketAddr) -> Self {
        self.proxy.listen_addr = addr;
        self
    }

    /// Configures wire framing limits enforced on every proxied connection.
    #[must_use]
    pub const fn with_frame_limits(mut self, limits: limits::FrameLimits) -> Self {
        self.proxy.frame_limits = limits;
        self
    }

    /// Configures the maximum wait for terminated backends to leave `pg_stat_activity`.
    #[must_use]
    pub const fn with_teardown_timeout(mut self, timeout: Duration) -> Self {
        self.proxy.timings.teardown_timeout = timeout;
        self
    }

    /// Configures the delay before querying `pg_blocking_pids()` for an active unit.
    #[must_use]
    pub const fn with_wait_observation_delay(mut self, delay: Duration) -> Self {
        self.proxy.timings.wait_observation_delay = delay;
        self
    }

    /// Configures the grace period waiting for an expected forced-prefix or strict scripted
    /// worker to arrive before emitting `ScheduleDiverged`.
    #[must_use]
    pub const fn with_prefix_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.proxy.timings.prefix_arrival_timeout = timeout;
        self
    }

    /// Configures the grace period waiting for other registered, non-parked workers to arrive
    /// before dispatching a non-strict step in `WaitAndRelationLocks` mode.
    #[must_use]
    pub const fn with_step_arrival_timeout(mut self, timeout: Duration) -> Self {
        self.proxy.timings.step_arrival_timeout = timeout;
        self
    }

    /// Configures whether `pgsim-proxy` queries `pg_locks` for relation-lock DPOR footprints.
    #[must_use]
    pub const fn with_lock_observation(mut self, mode: proxy_config::LockObservationMode) -> Self {
        self.proxy.lock_observation = mode;
        self
    }

    /// Configures how `pgsim-proxy` attributes accepted client connections to logical workers.
    #[must_use]
    pub const fn with_attribution(mut self, mode: proxy_config::AttributionMode) -> Self {
        self.proxy.attribution = mode;
        self
    }

    /// Configures whether SQL time functions use wall-clock time or a deterministic virtual clock.
    #[must_use]
    pub const fn with_clock(mut self, clock: clock::ClockPolicy) -> Self {
        self.proxy.clock = clock;
        self
    }

    /// Enables a deterministic virtual SQL clock configured by `config`.
    #[must_use]
    pub const fn with_virtual_clock(mut self, config: clock::VirtualClockConfig) -> Self {
        self.proxy.clock = clock::ClockPolicy::Virtual(config);
        self
    }

    /// Configures upstream and client TLS policies for proxied and control connections.
    #[must_use]
    pub fn with_tls(mut self, policy: tls::TlsPolicy) -> Self {
        self.proxy.tls = policy;
        self
    }

    /// Sets the deterministic seed recorded in the output trace.
    #[must_use]
    pub const fn with_seed(mut self, seed: ids::Seed) -> Self {
        self.seed = seed;
        self
    }

    /// Sets the exploration mode recorded in the output trace.
    #[must_use]
    pub const fn with_mode(mut self, mode: policy::ExplorationMode) -> Self {
        self.mode = mode;
        self
    }

    /// Explicitly overrides the isolation level reported to fault-gating policies.
    ///
    /// This field is the single authority for isolation overrides and is applied exclusively when
    /// building the proxy configuration via [`Self::to_proxy_config`].
    #[must_use]
    pub const fn with_isolation_override(mut self, level: fault::IsolationLevel) -> Self {
        self.isolation_override = Some(level);
        self
    }

    /// Sets SQL statements executed on the control connection before workers begin running.
    #[must_use]
    pub fn with_reset_sql(mut self, sql: impl Into<String>) -> Self {
        self.reset_sql = Some(sql.into());
        self
    }

    /// Appends a single scheduled external side-effect fault to this configuration.
    #[must_use]
    pub fn with_external_fault(mut self, fault: effect::ScheduledExternalFault) -> Self {
        self.external_faults.push(fault);
        self
    }

    /// Replaces the scheduled external side-effect fault plan on this configuration.
    #[must_use]
    pub fn with_external_faults(mut self, plan: effect::ExternalFaultPlan) -> Self {
        self.external_faults = plan;
        self
    }

    /// Returns a cloned [`proxy_config::ProxyConfig`] with [`Self::isolation_override`] applied
    /// when present.
    #[must_use]
    pub(crate) fn to_proxy_config(&self) -> proxy_config::ProxyConfig {
        let mut cfg = self.proxy.clone();

        if let Some(level) = self.isolation_override {
            cfg.isolation_level = level;
        }

        cfg
    }
}
