//! Focused error type for `pgsim-testdb` server discovery, leases, and proxy fixtures.

use std::{net::SocketAddr, time::Duration};

use thiserror::Error;

/// Errors returned by [`crate::TestPostgres`], [`crate::TestProxy`], and [`crate::url`] helpers.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TestPostgresError {
    /// Filesystem or socket I/O failure.
    #[error("test postgres I/O error: {0}")]
    Io(#[from] std::io::Error),
    /// PostgreSQL client query or connection error.
    #[error("test postgres query error: {0}")]
    Postgres(#[from] tokio_postgres::Error),
    /// Error from `pgsim-proxy` startup or shutdown.
    #[error("test proxy error: {0}")]
    Proxy(#[from] pgsim_proxy::error::ProxyError),
    /// Unrecognized value in `PGSIM_TEST_BACKEND`.
    #[error(
        "invalid {} value `{value}` (expected auto, local, native, or docker)",
        crate::ENV_BACKEND
    )]
    InvalidBackend {
        /// Raw environment value.
        value: String,
    },
    /// Invalid numeric port in `PGSIM_PG_PORT`.
    #[error("invalid PGSIM_PG_PORT value `{value}` (expected 1..=65535)")]
    InvalidPort {
        /// Raw environment value.
        value: String,
    },
    /// Local `pg-up` server was requested explicitly but could not be reached.
    #[error("local PostgreSQL at {addr} is unavailable: {reason}")]
    LocalUnavailable {
        /// Probed socket address.
        addr: SocketAddr,
        /// Failure detail.
        reason: String,
    },
    /// Native PostgreSQL CLI binaries were requested but not available on `PATH`.
    #[error("native PostgreSQL unavailable: {reason}")]
    NativeUnavailable {
        /// Failure detail.
        reason: String,
    },
    /// Initializing or starting the ephemeral native PostgreSQL cluster failed.
    #[error("failed to start ephemeral native PostgreSQL: {detail}")]
    NativeStartFailed {
        /// Error detail and trailing `postgres.log` lines when available.
        detail: String,
    },
    /// Starting or connecting to the `testcontainers` PostgreSQL container failed.
    #[error("failed to start PostgreSQL container: {detail}")]
    ContainerStartFailed {
        /// Error detail from Docker / `testcontainers`.
        detail: String,
    },
    /// Docker backend was requested (or reached as fallback) without the `testcontainers`
    /// feature enabled.
    #[error(
        "docker backend requested, but pgsim-testdb was built without the `testcontainers` feature (set DATABASE_URL, install native initdb/postgres, or enable `--features testcontainers`)"
    )]
    DockerFeatureDisabled,
    /// The PostgreSQL server did not accept queries before the readiness deadline.
    #[error("postgres did not become ready within {timeout:?}: {detail}")]
    StartupTimeout {
        /// Configured readiness deadline.
        timeout: Duration,
        /// Most recent probe failure.
        detail: String,
    },
    /// A PostgreSQL connection URL could not be parsed into a valid TCP endpoint.
    #[error("invalid database URL `{url}`: {reason}")]
    InvalidDatabaseUrl {
        /// Raw URL string.
        url: String,
        /// Static explanation of the parse failure.
        reason: &'static str,
    },
    /// Database identifier failed the strict `pgsim_test_<alnum_or_underscore>` allowlist.
    #[error("invalid isolated test database name `{db_name}`")]
    InvalidDatabaseName {
        /// Rejected database name.
        db_name: String,
    },
    /// Could not acquire the advisory lock for a newly generated database name.
    #[error("advisory lock already held for database `{db_name}`")]
    LeaseUnavailable {
        /// Locked database name.
        db_name: String,
    },
    /// Dedicated advisory-lock lease worker thread stopped unexpectedly.
    #[error("advisory-lock lease worker is closed")]
    LeaseClosed,
    /// Dropping an isolated database exceeded [`crate::DEFAULT_CLEANUP_TIMEOUT`].
    #[error("timed out dropping isolated database `{db_name}` after {timeout:?}")]
    CleanupTimeout {
        /// Configured cleanup deadline.
        timeout: Duration,
        /// Database name that failed to drop in time.
        db_name: String,
    },
    /// Spawned task inside [`crate::TestPostgres::with_db`] was cancelled without panicking.
    #[error("TestPostgres::with_db task cancelled: {detail}")]
    TaskCancelled {
        /// Cancellation detail from Tokio.
        detail: String,
    },
}
