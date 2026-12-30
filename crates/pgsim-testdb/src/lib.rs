//! Ephemeral zero-zombie real-PostgreSQL test database harness and proxy fixtures.
//!
//! Discovers a shared PostgreSQL server once per active test wave in 4-tier order:
//! 1. `PGSIM_TEST_DATABASE_URL` or `DATABASE_URL` (explicit URL, e.g. CI matrix).
//! 2. Local `pg-up` TCP cluster on `127.0.0.1:${PGSIM_PG_PORT:-54319}`.
//! 3. Ephemeral native PostgreSQL (`initdb` + `postgres` + `pg_ctl` on `PATH`), cleaned up on
//!    drop.
//! 4. Ephemeral `testcontainers` PostgreSQL 18 container (requires the `testcontainers` feature),
//!    removed on drop (opt in to reuse with `PGSIM_TEST_REUSE_DOCKER=1|true`).
//!
//! Set `PGSIM_TEST_BACKEND=local|native|docker` to restrict backend selection. Every
//! [`TestPostgres`] holds an advisory-lock lease on its isolated database
//! (`pgsim_test_<pid>_<nonce>_<seq>`) and drops only that database via
//! `DROP DATABASE IF EXISTS ... WITH (FORCE)` on [`TestPostgres::shutdown`],
//! [`TestPostgres::with_db`], or [`Drop`].

#![forbid(unsafe_code)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme {}

use std::{
    collections::hash_map::RandomState,
    env,
    future::Future,
    hash::{BuildHasher, Hasher},
    net::SocketAddr,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use pgsim_proxy::config;
use tokio::task::JoinHandle;

pub mod error;
mod lease;
mod native_pg;
pub mod proxy;
mod server;
pub mod temp;
pub mod url;

pub use error::TestPostgresError;
pub use lease::IsolatedDbName;
pub use proxy::TestProxy;
pub use temp::TempTraceFile;

/// Primary environment variable selecting an explicit PostgreSQL server URL.
pub const ENV_URL: &str = "PGSIM_TEST_DATABASE_URL";

/// Fallback environment variable selecting an explicit PostgreSQL server URL.
pub const FALLBACK_ENV_URL: &str = "DATABASE_URL";

/// Environment variable selecting the backend discovery mode (`auto`, `local`, `native`, or
/// `docker`).
pub const ENV_BACKEND: &str = "PGSIM_TEST_BACKEND";

/// Environment variable opting into reusing the named `pgsim-test-pg18` Docker container.
pub const ENV_REUSE_DOCKER: &str = "PGSIM_TEST_REUSE_DOCKER";

/// Default local TCP port used by `flake.nix`'s `pg-up`.
pub const DEFAULT_PG_UP_PORT: u16 = 54319;

/// Default PostgreSQL user created for local `pg-up`, native, and container instances.
pub const DEFAULT_PG_USER: &str = "postgres";

/// Default maintenance database name used to create and drop per-test databases.
pub const DEFAULT_PG_DATABASE: &str = "postgres";

/// Timeout for probing whether a local `pg-up` TCP server is reachable and accepting queries.
pub const DEFAULT_PG_UP_PROBE_TIMEOUT: Duration = Duration::from_millis(500);

/// Timeout for probing an explicitly configured `PGSIM_TEST_DATABASE_URL` or `DATABASE_URL`.
pub const DEFAULT_EXISTING_PROBE_TIMEOUT: Duration = Duration::from_secs(5);

/// Maximum time spent waiting for a newly started PostgreSQL server to accept queries.
pub const DEFAULT_STARTUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Maximum time spent dropping an isolated database or removing an ephemeral Docker container.
pub const DEFAULT_CLEANUP_TIMEOUT: Duration = Duration::from_secs(10);

/// Poll interval while waiting for a PostgreSQL server to accept queries.
pub const DEFAULT_READY_POLL_INTERVAL: Duration = Duration::from_millis(50);

/// Prefix used for per-test isolated databases.
const DATABASE_PREFIX: &str = "pgsim_test_";

/// Maximum attempts to allocate a unique isolated database name on lock/name collision.
const CREATE_DB_MAX_ATTEMPTS: usize = 8;

/// Monotonic counter guaranteeing unique database names within one process.
static DATABASE_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Per-process random nonce preventing collisions across PID namespaces sharing one server.
static PROCESS_NONCE: OnceLock<u32> = OnceLock::new();

fn process_nonce() -> u32 {
    *PROCESS_NONCE.get_or_init(|| {
        let mut hasher = RandomState::new().build_hasher();
        hasher.write_u32(std::process::id());
        if let Ok(elapsed) = SystemTime::now().duration_since(UNIX_EPOCH) {
            hasher.write_u128(elapsed.as_nanos());
        }

        let hash = hasher.finish();
        ((hash >> 32) ^ hash) as u32
    })
}

/// Guard aborting a spawned test task if [`TestPostgres::with_db`] is cancelled before completion.
struct AbortOnDrop<T>(Option<JoinHandle<T>>);

impl<T> AbortOnDrop<T> {
    const fn new(handle: JoinHandle<T>) -> Self {
        Self(Some(handle))
    }

    async fn wait(&mut self) -> Option<Result<T, tokio::task::JoinError>> {
        // Safe to await without taking ownership: if the caller cancels `wait()`, `Drop` still
        // aborts the inner `JoinHandle` before `TestPostgres` drops the database.
        let handle = self.0.as_mut()?;
        let res = handle.await;
        self.0 = None;

        Some(res)
    }
}

impl<T> Drop for AbortOnDrop<T> {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

/// Backend discovery policy controlled by [`ENV_BACKEND`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum TestBackend {
    /// Try explicit URL, local `pg-up`, ephemeral native PostgreSQL, then Docker.
    Auto,
    /// Use only explicit URL or local `pg-up` (never spawn native PG or Docker).
    Local,
    /// Force ephemeral native PostgreSQL via `initdb` + `postgres` + `pg_ctl`.
    Native,
    /// Force `testcontainers` PostgreSQL 18 (ignoring URL, `pg-up`, and native PG).
    Docker,
}

impl TestBackend {
    /// Parses [`ENV_BACKEND`], defaulting to [`Self::Auto`] when unset or empty.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError::InvalidBackend`] for unrecognized values.
    pub fn from_env() -> Result<Self, TestPostgresError> {
        let raw = env::var(ENV_BACKEND).ok();
        Self::parse(raw.as_deref())
    }

    fn parse(raw: Option<&str>) -> Result<Self, TestPostgresError> {
        let Some(raw) = raw else {
            return Ok(Self::Auto);
        };

        let normalized = raw.trim().to_ascii_lowercase();
        match normalized.as_str() {
            "" | "auto" => Ok(Self::Auto),
            "local" => Ok(Self::Local),
            "native" => Ok(Self::Native),
            "docker" => Ok(Self::Docker),
            _ => Err(TestPostgresError::InvalidBackend {
                value: raw.to_owned(),
            }),
        }
    }
}

/// Lifecycle state of an isolated database lease held by [`TestPostgres`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseState {
    Active,
    Released,
}

/// Cheaply clonable handle to an isolated per-test PostgreSQL database.
#[derive(Debug, Clone)]
pub struct TestDb {
    endpoint: config::UpstreamEndpoint,
    db_url: String,
    db_name: IsolatedDbName,
    tcp_addr: SocketAddr,
}

impl TestDb {
    fn new(
        endpoint: config::UpstreamEndpoint,
        db_name: IsolatedDbName,
        tcp_addr: SocketAddr,
    ) -> Self {
        let db_url = endpoint.to_string();

        Self {
            endpoint,
            db_url,
            db_name,
            tcp_addr,
        }
    }

    /// Returns the parsed upstream endpoint targeting this isolated database.
    #[must_use]
    pub const fn endpoint(&self) -> &config::UpstreamEndpoint {
        &self.endpoint
    }

    /// Returns the shared server's TCP listen address.
    #[must_use]
    pub const fn tcp_addr(&self) -> SocketAddr {
        self.tcp_addr
    }

    /// Returns the isolated database name (`pgsim_test_<pid>_<nonce>_<seq>`).
    #[must_use]
    pub fn db_name(&self) -> &str {
        self.db_name.as_str()
    }

    /// Returns the connection URL targeting this isolated database.
    #[must_use]
    pub fn database_url(&self) -> &str {
        &self.db_url
    }

    /// Builds a connection URL setting `application_name` for this isolated database.
    #[must_use]
    pub fn connection_url_with_app_name(&self, app_name: &str) -> String {
        self.endpoint
            .with_query_param("application_name", app_name)
            .to_string()
    }

    /// Opens a `tokio-postgres` client connected to this isolated database and spawns its I/O
    /// driver.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError::Postgres`] if connecting fails.
    pub async fn connect(&self) -> Result<tokio_postgres::Client, TestPostgresError> {
        Self::connect_url(self.database_url()).await
    }

    /// Opens a `tokio-postgres` client connected to `url` and spawns its I/O driver.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError::Postgres`] if connecting fails.
    pub async fn connect_url(url: &str) -> Result<tokio_postgres::Client, TestPostgresError> {
        let (client, connection) = tokio_postgres::connect(url, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(client)
    }
}

/// Handle to an isolated per-test PostgreSQL database on a shared server.
///
/// Holds an advisory-lock lease on `db_name` for its lifetime and always drops only the exact
/// database it created (`DROP DATABASE IF EXISTS "<db>" WITH (FORCE)`) on [`Self::shutdown`],
/// [`Self::with_db`], or [`Drop`].
///
/// Async callers — especially on single-threaded (`current_thread`) Tokio runtimes — should prefer
/// [`Self::with_db`] or [`Self::shutdown`] over relying on synchronous [`Drop`], which waits up
/// to [`DEFAULT_CLEANUP_TIMEOUT`].
pub struct TestPostgres {
    server: Arc<server::SharedServer>,
    handle: TestDb,
    lease_state: LeaseState,
}

impl TestPostgres {
    /// Starts or attaches to the shared PostgreSQL server, acquires a session advisory lock, and
    /// creates an isolated database named `pgsim_test_<pid>_<nonce>_<seq>`.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError`] if backend discovery, server startup, lease acquisition, or
    /// `CREATE DATABASE` fails.
    pub async fn start() -> Result<Self, TestPostgresError> {
        let shared = server::SharedServer::get().await?;
        let nonce = process_nonce();
        let mut last_err = None;

        for _ in 0..CREATE_DB_MAX_ATTEMPTS {
            let seq = DATABASE_COUNTER.fetch_add(1, Ordering::Relaxed);
            let raw_name = format!("{DATABASE_PREFIX}{}_{nonce:08x}_{seq}", std::process::id());
            let db_name = IsolatedDbName::new(raw_name)?;

            match shared.lease().create_isolated_db(&db_name).await {
                Ok(()) => {
                    let db_endpoint = shared.admin_endpoint().with_database(db_name.as_str());
                    let handle = TestDb::new(db_endpoint, db_name, shared.tcp_addr());

                    return Ok(Self {
                        server: shared,
                        handle,
                        lease_state: LeaseState::Active,
                    });
                }
                Err(err) if Self::is_db_name_collision(&err) => {
                    last_err = Some(err);
                }
                Err(err) => return Err(err),
            }
        }

        Err(last_err.unwrap_or(TestPostgresError::LeaseClosed))
    }

    fn is_db_name_collision(err: &TestPostgresError) -> bool {
        match err {
            TestPostgresError::LeaseUnavailable { .. } => true,
            TestPostgresError::Postgres(pg_err) => {
                pg_err.code() == Some(&tokio_postgres::error::SqlState::DUPLICATE_DATABASE)
            }
            _ => false,
        }
    }

    /// Runs `f` against a freshly provisioned isolated database, guaranteeing bounded async cleanup
    /// even if `f` panics or this future is cancelled.
    ///
    /// Cleanup failures are reported to `stderr`; panics raised by `f` are resumed with their
    /// original payload via [`std::panic::resume_unwind`].
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError`] if starting PostgreSQL fails or if the spawned task is
    /// cancelled externally.
    pub async fn with_db<F, Fut, T>(f: F) -> Result<T, TestPostgresError>
    where
        F: FnOnce(TestDb) -> Fut,
        Fut: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let pg = Self::start().await?;
        let db_name = pg.handle.db_name.clone();
        let fut = f(pg.handle());
        // Declared after `pg` so cancellation drops `task_guard` (aborting `fut`) before `pg`
        // force-drops the database.
        let mut task_guard = AbortOnDrop::new(tokio::spawn(fut));
        let Some(task_result) = task_guard.wait().await else {
            return Err(TestPostgresError::TaskCancelled {
                detail: "spawned task handle missing".to_owned(),
            });
        };

        if let Err(err) = pg.shutdown().await {
            tracing::warn!(%db_name, %err, "failed to drop isolated database");
        }

        match task_result {
            Ok(value) => Ok(value),
            Err(join_err) => match join_err.try_into_panic() {
                Ok(payload) => std::panic::resume_unwind(payload),
                Err(cancelled) => Err(TestPostgresError::TaskCancelled {
                    detail: cancelled.to_string(),
                }),
            },
        }
    }

    /// Returns a cheaply clonable [`TestDb`] handle for this isolated database.
    #[must_use]
    pub fn handle(&self) -> TestDb {
        self.handle.clone()
    }

    /// Returns the shared server's TCP listen address.
    #[must_use]
    pub const fn tcp_addr(&self) -> SocketAddr {
        self.handle.tcp_addr()
    }

    /// Returns the isolated database name (`pgsim_test_<pid>_<nonce>_<seq>`).
    #[must_use]
    pub fn db_name(&self) -> &str {
        self.handle.db_name()
    }

    /// Returns the connection URL targeting this isolated database.
    #[must_use]
    pub fn database_url(&self) -> &str {
        self.handle.database_url()
    }

    /// Builds a connection URL setting `application_name` for this isolated database.
    #[must_use]
    pub fn connection_url_with_app_name(&self, app_name: &str) -> String {
        self.handle.connection_url_with_app_name(app_name)
    }

    /// Opens a `tokio-postgres` client connected to this isolated database and spawns its I/O
    /// driver.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError::Postgres`] if connecting fails.
    pub async fn connect(&self) -> Result<tokio_postgres::Client, TestPostgresError> {
        self.handle.connect().await
    }

    /// Force-drops this isolated database (`DROP DATABASE IF EXISTS ... WITH (FORCE)`) and
    /// releases its advisory lock.
    ///
    /// # Errors
    ///
    /// Returns [`TestPostgresError`] if dropping the database or releasing its advisory lock fails
    /// or times out.
    pub async fn shutdown(mut self) -> Result<(), TestPostgresError> {
        if self.lease_state == LeaseState::Released {
            return Ok(());
        }

        self.lease_state = LeaseState::Released;
        self.server
            .lease()
            .drop_isolated_db(&self.handle.db_name)
            .await
    }
}

impl Drop for TestPostgres {
    fn drop(&mut self) {
        if self.lease_state == LeaseState::Released {
            return;
        }

        self.lease_state = LeaseState::Released;

        if let Err(err) = self
            .server
            .lease()
            .drop_isolated_db_blocking(&self.handle.db_name)
        {
            tracing::warn!(
                db_name = %self.handle.db_name,
                %err,
                "failed to drop isolated database in Drop"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::{Arc as StdArc, Mutex as StdMutex};

    use super::*;

    #[test]
    fn test_backend_parse_accepts_known_values_and_rejects_invalid() {
        assert_eq!(TestBackend::parse(None).unwrap(), TestBackend::Auto);
        assert_eq!(TestBackend::parse(Some("")).unwrap(), TestBackend::Auto);
        assert_eq!(TestBackend::parse(Some("  ")).unwrap(), TestBackend::Auto);
        assert_eq!(TestBackend::parse(Some("AUTO")).unwrap(), TestBackend::Auto);
        assert_eq!(
            TestBackend::parse(Some(" local ")).unwrap(),
            TestBackend::Local
        );
        assert_eq!(
            TestBackend::parse(Some("Native")).unwrap(),
            TestBackend::Native
        );
        assert_eq!(
            TestBackend::parse(Some("Docker")).unwrap(),
            TestBackend::Docker
        );
        assert!(matches!(
            TestBackend::parse(Some("invalid")),
            Err(TestPostgresError::InvalidBackend { value }) if value == "invalid"
        ));
    }

    #[tokio::test]
    async fn isolated_database_lifecycle_and_drop() {
        let observer_pg = TestPostgres::start().await.unwrap();
        let pg = TestPostgres::start().await.unwrap();
        let db_name = pg.db_name().to_owned();
        let admin_url = pg.server.admin_endpoint().to_string();

        let client = pg.connect().await.unwrap();
        let current: String = client
            .query_one("SELECT current_database()", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(current, db_name);
        drop(client);

        pg.shutdown().await.unwrap();

        let admin = TestDb::connect_url(&admin_url).await.unwrap();
        let exists: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&db_name],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(exists, 0);

        observer_pg.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn with_db_drops_database_when_closure_panics() {
        let observer_pg = TestPostgres::start().await.unwrap();
        let admin_url = observer_pg.server.admin_endpoint().to_string();
        let captured = StdArc::new(StdMutex::new(None::<String>));
        let captured_clone = StdArc::clone(&captured);

        let panicked = tokio::spawn(async move {
            let _ = TestPostgres::with_db(move |db| async move {
                *captured_clone.lock().unwrap() = Some(db.db_name().to_owned());
                panic!("intentional panic inside with_db");
            })
            .await;
        })
        .await;

        assert!(panicked.is_err());
        let dropped_name = captured.lock().unwrap().clone().expect("db name recorded");

        let admin = TestDb::connect_url(&admin_url).await.unwrap();
        let exists: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&dropped_name],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(exists, 0, "expected panicked with_db DB to be dropped");

        observer_pg.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn orphan_reaper_drops_unowned_db_and_preserves_live_db() {
        let live_pg = TestPostgres::start().await.unwrap();
        let live_name = live_pg.db_name().to_owned();
        let admin_endpoint = live_pg.server.admin_endpoint().clone();
        let admin_url = admin_endpoint.to_string();
        let orphan_name = format!("pgsim_test_orphan_{}", std::process::id());

        let admin = TestDb::connect_url(&admin_url).await.unwrap();
        let _ = admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS \"{orphan_name}\" WITH (FORCE)"
            ))
            .await;
        admin
            .batch_execute(&format!("CREATE DATABASE \"{orphan_name}\""))
            .await
            .unwrap();

        // Use a second LeaseManager session to simulate another test process starting up.
        let reaper = lease::LeaseManager::start(&admin_endpoint).unwrap();
        reaper.reap_orphan_databases().await.unwrap();
        drop(reaper);

        // Same-session reap must also preserve databases owned by this session.
        live_pg
            .server
            .lease()
            .reap_orphan_databases()
            .await
            .unwrap();

        let orphan_exists: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&orphan_name],
            )
            .await
            .unwrap()
            .get(0);
        let live_exists: i64 = admin
            .query_one(
                "SELECT count(*) FROM pg_database WHERE datname = $1",
                &[&live_name],
            )
            .await
            .unwrap()
            .get(0);

        assert_eq!(orphan_exists, 0, "expected orphan database to be reaped");
        assert_eq!(live_exists, 1, "expected live leased database to survive");

        live_pg.shutdown().await.unwrap();
    }
}
