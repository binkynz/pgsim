//! Shared PostgreSQL server discovery (`DATABASE_URL` -> local `pg-up` -> ephemeral native PG ->
//! optional `testcontainers` PG 18).

#[cfg(feature = "testcontainers")]
use std::process::{Command, Stdio};
#[cfg(feature = "testcontainers")]
use std::sync::mpsc as std_mpsc;
use std::{
    env,
    net::{Ipv4Addr, SocketAddr},
    process::Child,
    sync::{Arc, Mutex, PoisonError, Weak},
    thread,
    time::{Duration, Instant as StdInstant},
};

use pgsim_proxy::config;
#[cfg(feature = "testcontainers")]
use testcontainers::{ContainerAsync, ImageExt, ReuseDirective, runners::AsyncRunner};
#[cfg(feature = "testcontainers")]
use testcontainers_modules::postgres::Postgres;
#[cfg(feature = "testcontainers")]
use tokio::time::sleep;
use tokio::{
    net::TcpStream,
    sync::{Mutex as AsyncMutex, oneshot},
    time::timeout,
};

use crate::{error, lease, native_pg, url};

/// Environment variable overriding the local `pg-up` TCP port (matching `flake.nix`).
const PG_PORT_ENV: &str = "PGSIM_PG_PORT";

/// PostgreSQL Docker image tag matching the repository's default `pg18` dev shell.
#[cfg(feature = "testcontainers")]
const PG_DOCKER_TAG: &str = "18";

/// Opt-in reusable container name shared across parallel test binaries when
/// `PGSIM_TEST_REUSE_DOCKER=1` is set.
#[cfg(feature = "testcontainers")]
const PG_DOCKER_CONTAINER_NAME: &str = "pgsim-test-pg18";

/// Maximum attempts when starting or attaching to a Docker container.
#[cfg(feature = "testcontainers")]
const PG_DOCKER_START_ATTEMPTS: usize = 8;

/// Initial delay between container startup retries.
#[cfg(feature = "testcontainers")]
const PG_DOCKER_INITIAL_RETRY_DELAY: Duration = Duration::from_millis(250);

/// Maximum backoff delay between container startup retries.
#[cfg(feature = "testcontainers")]
const PG_DOCKER_MAX_RETRY_DELAY: Duration = Duration::from_secs(2);

/// Poll interval while waiting for fallback `docker rm -f -v` subprocess to exit.
#[cfg(feature = "testcontainers")]
const DOCKER_RM_POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Deterministic PostgreSQL flags matching `flake.nix`'s `pg-up`.
pub(super) const PG_TEST_ARGS: &[&str] = &[
    "-c",
    "autovacuum=off",
    "-c",
    "max_parallel_workers_per_gather=0",
    "-c",
    "deadlock_timeout=30ms",
    "-c",
    "fsync=off",
    "-c",
    "synchronous_commit=off",
    "-c",
    "full_page_writes=off",
    "-c",
    "max_connections=200",
];

/// Waits for `child` to exit within `budget`, polling every `poll_interval`.
///
/// Kills and reaps `child` on timeout. Returns `true` if `child` exited before the deadline.
pub(super) fn wait_child_bounded(
    child: &mut Child,
    budget: Duration,
    poll_interval: Duration,
) -> bool {
    let deadline = StdInstant::now() + budget;

    loop {
        match child.try_wait() {
            Ok(Some(_)) => return true,
            Err(_) => return false,
            Ok(None) => {
                let now = StdInstant::now();
                if now >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    return false;
                }

                thread::sleep(poll_interval.min(deadline.saturating_duration_since(now)));
            }
        }
    }
}

/// Whether the discovered server may hold leftover `pgsim_test_*` databases from prior runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ReapPolicy {
    Reap,
    Skip,
}

/// Whether the Docker container is removed on drop or kept alive for reuse.
#[cfg(feature = "testcontainers")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DockerReuse {
    Ephemeral,
    Reuse,
}

/// Owned Docker container that removes itself on [`Drop`] unless opt-in reuse is enabled.
#[cfg(feature = "testcontainers")]
struct ManagedContainer {
    container: Option<ContainerAsync<Postgres>>,
    container_id: String,
    reuse: DockerReuse,
}

#[cfg(feature = "testcontainers")]
impl ManagedContainer {
    fn new(container: ContainerAsync<Postgres>, reuse: DockerReuse) -> Self {
        let container_id = container.id().to_owned();

        Self {
            container: Some(container),
            container_id,
            reuse,
        }
    }

    const fn reap_policy(&self) -> ReapPolicy {
        match self.reuse {
            DockerReuse::Reuse => ReapPolicy::Reap,
            DockerReuse::Ephemeral => ReapPolicy::Skip,
        }
    }

    fn container(&self) -> Option<&ContainerAsync<Postgres>> {
        self.container.as_ref()
    }

    fn docker_rm_with_timeout(container_id: &str, budget: Duration) {
        let Ok(mut child) = Command::new("docker")
            .args(["rm", "-f", "-v", container_id])
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
        else {
            return;
        };

        if !wait_child_bounded(&mut child, budget, DOCKER_RM_POLL_INTERVAL) {
            tracing::warn!(%container_id, "timed out running fallback docker rm -f -v");
        }
    }
}

#[cfg(feature = "testcontainers")]
impl Drop for ManagedContainer {
    fn drop(&mut self) {
        if self.reuse == DockerReuse::Reuse {
            return;
        }

        let Some(container) = self.container.take() else {
            return;
        };

        let container_id = self.container_id.clone();
        let (done_tx, done_rx) = std_mpsc::sync_channel(1);
        let _handle = thread::spawn(move || {
            let Ok(rt) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                let _ = done_tx.send(Err("failed to build cleanup runtime".to_owned()));
                return;
            };

            let status = match rt.block_on(timeout(crate::DEFAULT_CLEANUP_TIMEOUT, container.rm()))
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => Err(err.to_string()),
                Err(_) => Err(format!(
                    "timed out after {:?}",
                    crate::DEFAULT_CLEANUP_TIMEOUT
                )),
            };

            let _ = done_tx.send(status);
        });

        // Bound wait strictly so a stalled `testcontainers` async_drop never hangs Drop.
        match done_rx.recv_timeout(crate::DEFAULT_CLEANUP_TIMEOUT) {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::warn!(
                    %container_id,
                    %err,
                    "failed to remove ephemeral Docker container; attempting docker rm fallback"
                );
                Self::docker_rm_with_timeout(&container_id, crate::DEFAULT_CLEANUP_TIMEOUT);
            }
            Err(std_mpsc::RecvTimeoutError::Timeout) => {
                tracing::warn!(
                    %container_id,
                    timeout = ?crate::DEFAULT_CLEANUP_TIMEOUT,
                    "timed out removing ephemeral Docker container; attempting docker rm fallback"
                );
                Self::docker_rm_with_timeout(&container_id, crate::DEFAULT_CLEANUP_TIMEOUT);
            }
            Err(std_mpsc::RecvTimeoutError::Disconnected) => {
                tracing::warn!(
                    %container_id,
                    "cleanup worker exited unexpectedly; attempting docker rm fallback"
                );
                Self::docker_rm_with_timeout(&container_id, crate::DEFAULT_CLEANUP_TIMEOUT);
            }
        }
    }
}

/// Owned backend lifecycle paired with its orphan-reap policy.
enum ServerBackend {
    External,
    Native {
        _pg: Box<native_pg::EphemeralNativePg>,
    },
    #[cfg(feature = "testcontainers")]
    Docker {
        container: Box<ManagedContainer>,
    },
}

impl ServerBackend {
    const fn reap_policy(&self) -> ReapPolicy {
        match self {
            Self::External => ReapPolicy::Reap,
            Self::Native { .. } => ReapPolicy::Skip,
            #[cfg(feature = "testcontainers")]
            Self::Docker { container } => container.reap_policy(),
        }
    }
}

/// Process-wide barrier preventing a new ephemeral server from starting before the previous
/// server finishes synchronous teardown.
struct TeardownGate {
    active: usize,
    waiters: Vec<oneshot::Sender<()>>,
}

static TEARDOWN_GATE: Mutex<TeardownGate> = Mutex::new(TeardownGate {
    active: 0,
    waiters: Vec::new(),
});

fn lock_teardown_gate() -> std::sync::MutexGuard<'static, TeardownGate> {
    TEARDOWN_GATE.lock().unwrap_or_else(PoisonError::into_inner)
}

struct TeardownGuard;

impl TeardownGuard {
    fn acquire() -> Self {
        let mut gate = lock_teardown_gate();
        gate.active = gate.active.saturating_add(1);

        Self
    }

    async fn wait_for_idle() {
        loop {
            let rx = {
                let mut gate = lock_teardown_gate();
                if gate.active == 0 {
                    return;
                }

                let (tx, rx) = oneshot::channel();
                gate.waiters.push(tx);
                rx
            };

            let _ = rx.await;
        }
    }
}

impl Drop for TeardownGuard {
    fn drop(&mut self) {
        let waiters = {
            let mut gate = lock_teardown_gate();
            gate.active = gate.active.saturating_sub(1);
            if gate.active == 0 {
                std::mem::take(&mut gate.waiters)
            } else {
                Vec::new()
            }
        };

        for waiter in waiters {
            let _ = waiter.send(());
        }
    }
}

/// Result of backend discovery prior to starting [`lease::LeaseManager`].
struct DiscoveredServer {
    endpoint: config::UpstreamEndpoint,
    tcp_addr: SocketAddr,
    backend: ServerBackend,
}

/// Process-wide weak handle allowing the shared server to clean up as soon as the last
/// [`crate::TestPostgres`] drops.
static SHARED_SERVER: Mutex<Weak<SharedServer>> = Mutex::new(Weak::new());

/// Async mutex serializing discovery and initial orphan reaping across parallel test tasks.
static INIT_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

fn lock_shared_server() -> std::sync::MutexGuard<'static, Weak<SharedServer>> {
    SHARED_SERVER.lock().unwrap_or_else(PoisonError::into_inner)
}

/// Shared PostgreSQL server backing per-test isolated databases.
///
/// Field order is load-bearing: `lease` drops first so its connection closes before `_backend`
/// stops PostgreSQL, and `_teardown_guard` drops last to release the teardown barrier.
pub(super) struct SharedServer {
    endpoint: config::UpstreamEndpoint,
    tcp_addr: SocketAddr,
    lease: lease::LeaseManager,
    _backend: ServerBackend,
    _teardown_guard: TeardownGuard,
}

impl SharedServer {
    pub(super) async fn get() -> Result<Arc<Self>, error::TestPostgresError> {
        if let Some(existing) = lock_shared_server().upgrade() {
            return Ok(existing);
        }

        let _guard = INIT_LOCK.lock().await;
        if let Some(existing) = lock_shared_server().upgrade() {
            return Ok(existing);
        }

        TeardownGuard::wait_for_idle().await;
        if let Some(existing) = lock_shared_server().upgrade() {
            return Ok(existing);
        }

        let backend_policy = crate::TestBackend::from_env()?;
        let discovered = Self::discover(backend_policy).await?;
        let lease = lease::LeaseManager::start(&discovered.endpoint)?;

        if discovered.backend.reap_policy() == ReapPolicy::Reap {
            lease.reap_orphan_databases().await?;
        }

        let shared = Arc::new(Self {
            endpoint: discovered.endpoint,
            tcp_addr: discovered.tcp_addr,
            lease,
            _backend: discovered.backend,
            _teardown_guard: TeardownGuard::acquire(),
        });

        *lock_shared_server() = Arc::downgrade(&shared);

        Ok(shared)
    }

    pub(super) const fn admin_endpoint(&self) -> &config::UpstreamEndpoint {
        &self.endpoint
    }

    pub(super) const fn tcp_addr(&self) -> SocketAddr {
        self.tcp_addr
    }

    pub(super) const fn lease(&self) -> &lease::LeaseManager {
        &self.lease
    }

    pub(super) async fn ping_postgres(
        endpoint: &config::UpstreamEndpoint,
    ) -> Result<(), error::TestPostgresError> {
        let admin_url = endpoint.to_string();
        let (client, connection) =
            tokio_postgres::connect(&admin_url, tokio_postgres::NoTls).await?;
        let _driver = crate::AbortOnDrop::new(tokio::spawn(async move {
            let _ = connection.await;
        }));

        let result = client.simple_query("SELECT 1").await;
        drop(client);
        result?;

        Ok(())
    }

    async fn discover(
        backend: crate::TestBackend,
    ) -> Result<DiscoveredServer, error::TestPostgresError> {
        match backend {
            crate::TestBackend::Auto => Self::discover_auto().await,
            crate::TestBackend::Local => Self::discover_local().await,
            crate::TestBackend::Native => Self::start_native().await,
            crate::TestBackend::Docker => Self::start_docker().await,
        }
    }

    async fn discover_auto() -> Result<DiscoveredServer, error::TestPostgresError> {
        if let Some(url_str) = Self::explicit_env_url() {
            return Self::connect_existing(&url_str).await;
        }

        if let Some(server) = Self::try_local_pg_up().await? {
            return Ok(server);
        }

        if native_pg::PgBinaries::discover().is_some() {
            match Self::start_native().await {
                Ok(server) => return Ok(server),
                #[cfg(feature = "testcontainers")]
                Err(err) => {
                    tracing::warn!(
                        %err,
                        "ephemeral native PostgreSQL failed; falling back to Docker"
                    );
                }
                #[cfg(not(feature = "testcontainers"))]
                Err(err) => return Err(err),
            }
        }

        Self::start_docker().await
    }

    async fn discover_local() -> Result<DiscoveredServer, error::TestPostgresError> {
        if let Some(url_str) = Self::explicit_env_url() {
            return Self::connect_existing(&url_str).await;
        }

        let addr = Self::local_pg_up_addr()?;
        Self::probe_pg_up(addr).await
    }

    fn explicit_env_url() -> Option<String> {
        let primary = env::var(crate::ENV_URL).ok();
        let fallback = env::var(crate::FALLBACK_ENV_URL).ok();
        Self::select_explicit_url(primary.as_deref(), fallback.as_deref())
    }

    fn select_explicit_url(primary: Option<&str>, fallback: Option<&str>) -> Option<String> {
        for candidate in [primary, fallback].into_iter().flatten() {
            let trimmed = candidate.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_owned());
            }
        }

        None
    }

    #[cfg(feature = "testcontainers")]
    fn docker_reuse_policy() -> DockerReuse {
        let raw = env::var(crate::ENV_REUSE_DOCKER).ok();
        Self::parse_docker_reuse(raw.as_deref())
    }

    #[cfg(feature = "testcontainers")]
    fn parse_docker_reuse(raw: Option<&str>) -> DockerReuse {
        let normalized = raw.map(|v| v.trim().to_ascii_lowercase());
        match normalized.as_deref() {
            Some("1" | "true") => DockerReuse::Reuse,
            _ => DockerReuse::Ephemeral,
        }
    }

    fn local_pg_up_addr() -> Result<SocketAddr, error::TestPostgresError> {
        let raw = env::var(PG_PORT_ENV).ok();
        let port = Self::parse_pg_port(raw.as_deref())?;

        Ok(SocketAddr::from((Ipv4Addr::LOCALHOST, port)))
    }

    fn parse_pg_port(raw: Option<&str>) -> Result<u16, error::TestPostgresError> {
        let Some(raw) = raw else {
            return Ok(crate::DEFAULT_PG_UP_PORT);
        };

        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(crate::DEFAULT_PG_UP_PORT);
        }

        let parsed = trimmed
            .parse::<u16>()
            .map_err(|_| error::TestPostgresError::InvalidPort {
                value: raw.to_owned(),
            })?;
        if parsed == 0 {
            return Err(error::TestPostgresError::InvalidPort {
                value: raw.to_owned(),
            });
        }

        Ok(parsed)
    }

    async fn connect_existing(raw_url: &str) -> Result<DiscoveredServer, error::TestPostgresError> {
        let endpoint = url::parse_endpoint(raw_url)?;
        let tcp_addr = endpoint.tcp_addr().map_err(url::map_endpoint_error)?;

        timeout(
            crate::DEFAULT_EXISTING_PROBE_TIMEOUT,
            Self::ping_postgres(&endpoint),
        )
        .await
        .map_err(|_| error::TestPostgresError::StartupTimeout {
            timeout: crate::DEFAULT_EXISTING_PROBE_TIMEOUT,
            detail: "explicit PostgreSQL readiness query timed out".to_owned(),
        })??;

        Ok(DiscoveredServer {
            endpoint,
            tcp_addr,
            backend: ServerBackend::External,
        })
    }

    async fn try_local_pg_up() -> Result<Option<DiscoveredServer>, error::TestPostgresError> {
        let addr = Self::local_pg_up_addr()?;

        Ok(Self::probe_pg_up(addr).await.ok())
    }

    async fn probe_pg_up(addr: SocketAddr) -> Result<DiscoveredServer, error::TestPostgresError> {
        let connected = timeout(crate::DEFAULT_PG_UP_PROBE_TIMEOUT, TcpStream::connect(addr))
            .await
            .map_err(|_| error::TestPostgresError::LocalUnavailable {
                addr,
                reason: "TCP probe timed out".to_owned(),
            })?
            .map_err(|err| error::TestPostgresError::LocalUnavailable {
                addr,
                reason: err.to_string(),
            })?;
        drop(connected);

        let admin_url = format!(
            "postgres://{}@{addr}/{}",
            crate::DEFAULT_PG_USER,
            crate::DEFAULT_PG_DATABASE
        );
        let endpoint = url::parse_endpoint(&admin_url)?;

        timeout(
            crate::DEFAULT_PG_UP_PROBE_TIMEOUT,
            Self::ping_postgres(&endpoint),
        )
        .await
        .map_err(|_| error::TestPostgresError::LocalUnavailable {
            addr,
            reason: "PostgreSQL readiness query timed out".to_owned(),
        })??;

        Ok(DiscoveredServer {
            endpoint,
            tcp_addr: addr,
            backend: ServerBackend::External,
        })
    }

    async fn start_native() -> Result<DiscoveredServer, error::TestPostgresError> {
        let native = native_pg::EphemeralNativePg::start().await?;
        let endpoint = native.endpoint().clone();
        let tcp_addr = native.tcp_addr();

        Ok(DiscoveredServer {
            endpoint,
            tcp_addr,
            backend: ServerBackend::Native {
                _pg: Box::new(native),
            },
        })
    }

    #[cfg(not(feature = "testcontainers"))]
    async fn start_docker() -> Result<DiscoveredServer, error::TestPostgresError> {
        Err(error::TestPostgresError::DockerFeatureDisabled)
    }

    #[cfg(feature = "testcontainers")]
    async fn start_docker() -> Result<DiscoveredServer, error::TestPostgresError> {
        let reuse = Self::docker_reuse_policy();
        let container = Self::launch_docker_container(reuse).await?;
        // Wrap immediately so errors or cancellation during endpoint resolution / readiness polling
        // clean up via bounded ManagedContainer::drop instead of testcontainers' untimed Drop.
        let managed = ManagedContainer::new(container, reuse);
        let inner =
            managed
                .container()
                .ok_or_else(|| error::TestPostgresError::ContainerStartFailed {
                    detail: "container missing immediately after start".to_owned(),
                })?;
        let (endpoint, tcp_addr) = Self::resolve_docker_endpoint(inner).await?;
        Self::wait_until_ready(&endpoint).await?;

        Ok(DiscoveredServer {
            endpoint,
            tcp_addr,
            backend: ServerBackend::Docker {
                container: Box::new(managed),
            },
        })
    }

    #[cfg(feature = "testcontainers")]
    async fn launch_docker_container(
        reuse: DockerReuse,
    ) -> Result<ContainerAsync<Postgres>, error::TestPostgresError> {
        let mut last_error = String::new();

        for attempt in 0..PG_DOCKER_START_ATTEMPTS {
            let mut request = Postgres::default()
                .with_host_auth()
                .with_tag(PG_DOCKER_TAG)
                .with_cmd(PG_TEST_ARGS.iter().copied());

            if reuse == DockerReuse::Reuse {
                request = request
                    .with_container_name(PG_DOCKER_CONTAINER_NAME)
                    .with_reuse(ReuseDirective::Always);
            }

            match request.start().await {
                Ok(container) => return Ok(container),
                Err(err) => {
                    last_error = err.to_string();
                    if attempt + 1 < PG_DOCKER_START_ATTEMPTS {
                        let shift = u32::try_from(attempt.min(3)).unwrap_or(3);
                        let backoff = PG_DOCKER_INITIAL_RETRY_DELAY
                            .saturating_mul(1u32 << shift)
                            .min(PG_DOCKER_MAX_RETRY_DELAY);
                        sleep(backoff).await;
                    }
                }
            }
        }

        Err(error::TestPostgresError::ContainerStartFailed { detail: last_error })
    }

    #[cfg(feature = "testcontainers")]
    async fn resolve_docker_endpoint(
        container: &ContainerAsync<Postgres>,
    ) -> Result<(config::UpstreamEndpoint, SocketAddr), error::TestPostgresError> {
        let host = container.get_host().await.map_err(|err| {
            error::TestPostgresError::ContainerStartFailed {
                detail: err.to_string(),
            }
        })?;
        let port = container
            .get_host_port_ipv4(config::DEFAULT_POSTGRES_PORT)
            .await
            .map_err(|err| error::TestPostgresError::ContainerStartFailed {
                detail: err.to_string(),
            })?;

        let admin_url = format!(
            "postgres://{}@{host}:{port}/{}",
            crate::DEFAULT_PG_USER,
            crate::DEFAULT_PG_DATABASE
        );
        let endpoint = url::parse_endpoint(&admin_url)?;
        let tcp_addr = endpoint.tcp_addr().map_err(url::map_endpoint_error)?;

        Ok((endpoint, tcp_addr))
    }

    #[cfg(feature = "testcontainers")]
    async fn wait_until_ready(
        endpoint: &config::UpstreamEndpoint,
    ) -> Result<(), error::TestPostgresError> {
        let deadline = tokio::time::Instant::now() + crate::DEFAULT_STARTUP_TIMEOUT;

        loop {
            match Self::ping_postgres(endpoint).await {
                Ok(()) => return Ok(()),
                Err(err) => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(error::TestPostgresError::StartupTimeout {
                            timeout: crate::DEFAULT_STARTUP_TIMEOUT,
                            detail: err.to_string(),
                        });
                    }
                }
            }

            sleep(crate::DEFAULT_READY_POLL_INTERVAL).await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn explicit_url_prefers_primary_and_ignores_blank() {
        assert_eq!(
            SharedServer::select_explicit_url(
                Some(" postgres://primary/db "),
                Some("postgres://fallback/db"),
            ),
            Some("postgres://primary/db".to_owned())
        );
        assert_eq!(
            SharedServer::select_explicit_url(Some("   "), Some("postgres://fallback/db")),
            Some("postgres://fallback/db".to_owned())
        );
        assert_eq!(
            SharedServer::select_explicit_url(None, Some("postgres://fallback/db")),
            Some("postgres://fallback/db".to_owned())
        );
        assert_eq!(SharedServer::select_explicit_url(Some(""), None), None);
    }

    #[test]
    fn parse_pg_port_validates_bounds_and_defaults() {
        assert_eq!(
            SharedServer::parse_pg_port(None).unwrap(),
            crate::DEFAULT_PG_UP_PORT
        );
        assert_eq!(
            SharedServer::parse_pg_port(Some("  ")).unwrap(),
            crate::DEFAULT_PG_UP_PORT
        );
        assert_eq!(SharedServer::parse_pg_port(Some(" 55432 ")).unwrap(), 55432);
        assert!(matches!(
            SharedServer::parse_pg_port(Some("0")),
            Err(error::TestPostgresError::InvalidPort { value }) if value == "0"
        ));
        assert!(matches!(
            SharedServer::parse_pg_port(Some("70000")),
            Err(error::TestPostgresError::InvalidPort { value }) if value == "70000"
        ));
        assert!(matches!(
            SharedServer::parse_pg_port(Some("abc")),
            Err(error::TestPostgresError::InvalidPort { value }) if value == "abc"
        ));
    }

    #[cfg(feature = "testcontainers")]
    #[test]
    fn parse_docker_reuse_defaults_to_ephemeral() {
        assert_eq!(
            SharedServer::parse_docker_reuse(None),
            DockerReuse::Ephemeral
        );
        assert_eq!(
            SharedServer::parse_docker_reuse(Some("0")),
            DockerReuse::Ephemeral
        );
        assert_eq!(
            SharedServer::parse_docker_reuse(Some("1")),
            DockerReuse::Reuse
        );
        assert_eq!(
            SharedServer::parse_docker_reuse(Some(" true ")),
            DockerReuse::Reuse
        );
        assert_eq!(
            SharedServer::parse_docker_reuse(Some("True")),
            DockerReuse::Reuse
        );
        assert_eq!(
            SharedServer::parse_docker_reuse(Some("TRUE")),
            DockerReuse::Reuse
        );
    }

    #[cfg(not(feature = "testcontainers"))]
    #[tokio::test]
    async fn docker_backend_reports_disabled_feature() {
        let err = SharedServer::discover(crate::TestBackend::Docker)
            .await
            .err()
            .expect("docker backend should fail when testcontainers feature is disabled");

        assert!(matches!(
            err,
            error::TestPostgresError::DockerFeatureDisabled
        ));
    }
}
