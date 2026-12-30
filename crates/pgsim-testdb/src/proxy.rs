//! Reusable proxy runtime harness and PostgreSQL client connection helpers for tests.

use std::net::{Ipv4Addr, SocketAddr};

use pgsim_core::{coordinator, fault, ids, observer, policy};
use pgsim_proxy::{broker, config, pg_control, runtime};

use crate::{TestDb, error, url};

/// Managed [`runtime::ProxyRuntime`] test wrapper that signals shutdown and aborts tasks on
/// [`Drop`].
#[derive(Debug)]
pub struct TestProxy<P = policy::round_robin::RoundRobin> {
    runtime: runtime::ProxyRuntime<P>,
}

impl<P> TestProxy<P>
where
    P: policy::Policy + Send + 'static,
{
    /// Starts a [`runtime::ProxyRuntime`] with explicit configuration, runtime options,
    /// coordinator, and fault injector.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::Proxy`] if connecting to PostgreSQL, running `doctor()`,
    /// applying reset SQL, or binding listeners fails.
    pub async fn start<O, F>(
        proxy_cfg: config::ProxyConfig,
        options: runtime::RuntimeOptions<'_>,
        coord: coordinator::Coordinator<P, O>,
        fault_injector: F,
    ) -> Result<Self, error::TestPostgresError>
    where
        O: observer::Observer + Send + 'static,
        F: fault::FaultInjector + Send + 'static,
    {
        let runtime = runtime::ProxyRuntime::start(proxy_cfg, options, coord, fault_injector)
            .await
            .map_err(error::TestPostgresError::from)?;

        Ok(Self { runtime })
    }

    /// Returns the bound local socket address of the PostgreSQL proxy listener.
    #[must_use]
    pub const fn proxy_addr(&self) -> SocketAddr {
        self.runtime.proxy_addr()
    }

    /// Returns the bound local socket address of the Control RPC listener, if enabled.
    #[must_use]
    pub const fn rpc_addr(&self) -> Option<SocketAddr> {
        self.runtime.rpc_addr()
    }

    /// Returns a shared reference to the broker command handle.
    #[must_use]
    pub const fn handle(&self) -> &broker::BrokerHandle {
        self.runtime.handle()
    }

    /// Returns the preflight doctor report captured during startup.
    #[must_use]
    pub const fn doctor(&self) -> &pg_control::DoctorReport {
        self.runtime.doctor()
    }

    /// Requests graceful shutdown and awaits all runtime tasks.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::Proxy`] if the broker, proxy listener, or RPC listener
    /// returned an error or panicked.
    pub async fn shutdown(self) -> Result<broker::BrokerOutcome, error::TestPostgresError> {
        let outcome = self.runtime.shutdown().await?;

        Ok(outcome)
    }

    /// Requests graceful shutdown, returning both the broker outcome and the owned policy `P`.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::Proxy`] if the broker task panicked or was already
    /// drained.
    pub async fn shutdown_with_policy(
        self,
    ) -> Result<broker::BrokerRunOutput<P>, error::TestPostgresError> {
        let output = self.runtime.shutdown_with_policy().await?;

        Ok(output)
    }

    /// Signals shutdown and aborts any tasks that fail to stop before the shutdown join deadline.
    pub async fn abort_and_join(self) {
        self.runtime.abort_and_join().await;
    }
}

impl TestProxy<policy::round_robin::RoundRobin> {
    /// Rewrites `upstream_url` to connect through `proxy_addr` with the given `application_name`.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::InvalidDatabaseUrl`] if `upstream_url` cannot be parsed.
    pub fn worker_url(
        upstream_url: &str,
        proxy_addr: SocketAddr,
        app_name: &str,
    ) -> Result<String, error::TestPostgresError> {
        let endpoint = url::parse_endpoint(upstream_url)?;

        Ok(endpoint
            .rewrite_endpoint_with_app_name(proxy_addr, app_name)
            .to_string())
    }

    /// Opens a `tokio-postgres` client connected to `url` and spawns its I/O driver task.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError::Postgres`] if connecting fails.
    pub async fn connect_client(
        url: &str,
    ) -> Result<tokio_postgres::Client, error::TestPostgresError> {
        TestDb::connect_url(url).await
    }

    /// Starts a [`runtime::ProxyRuntime`] bound to an ephemeral localhost port with a
    /// round-robin coordinator and explicit isolation override.
    ///
    /// # Errors
    ///
    /// Returns [`error::TestPostgresError`] if parsing the upstream URL, running `doctor()`, or
    /// starting the proxy fails.
    pub async fn start_with_faults<F>(
        upstream_url: &str,
        seed: ids::Seed,
        mode: policy::ExplorationMode,
        fault_injector: F,
        isolation_level: fault::IsolationLevel,
    ) -> Result<Self, error::TestPostgresError>
    where
        F: fault::FaultInjector + Send + 'static,
    {
        let listen = SocketAddr::from((Ipv4Addr::LOCALHOST, 0));
        let upstream = url::parse_endpoint(upstream_url)?;
        let cfg = config::ProxyConfig::new(listen, upstream);
        let options =
            runtime::RuntimeOptions::new(seed, mode).with_isolation_override(isolation_level);
        let coord = coordinator::Coordinator::with_observer(
            policy::round_robin::RoundRobin::new(),
            observer::Noop,
        );

        Self::start(cfg, options, coord, fault_injector).await
    }
}
