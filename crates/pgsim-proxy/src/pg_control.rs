//! Dedicated out-of-band PostgreSQL control connection for doctor checks, lock-wait observation,
//! and synchronous backend teardown.

use std::{fmt, future::Future, pin::Pin, time::Duration};

use pgsim_core::{clock, fault, policy::dpor::dependence};
use pgwire_core::cancel;
use tokio::time::{Instant, sleep};

use crate::{config, error, tls};

/// Boxed `Send` future alias keeping [`ControlBackend`] object-safe.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Severity outcome for an individual preflight doctor check.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum DoctorStatus {
    /// Setting matches deterministic simulation recommendations.
    Pass,
    /// Setting differs from recommendations and may reduce determinism or performance.
    Warn,
    /// Required capability (such as `pg_stat_activity` visibility) is unavailable.
    Fail,
}

/// Result of a single PostgreSQL environment preflight check.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DoctorCheck {
    /// Short identifier of the setting or privilege checked.
    pub name: String,
    /// Outcome status.
    pub status: DoctorStatus,
    /// Observed value or explanatory message.
    pub detail: String,
}

/// Aggregated result of [`ControlBackend::doctor`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct DoctorReport {
    /// Individual check outcomes in deterministic order.
    pub checks: Vec<DoctorCheck>,
    /// Server default `transaction_isolation` mapped into [`fault::IsolationLevel`].
    pub detected_isolation: fault::IsolationLevel,
}

impl DoctorReport {
    /// Creates a [`DoctorReport`] from ordered check results and the detected isolation level.
    #[must_use]
    pub const fn new(checks: Vec<DoctorCheck>, detected_isolation: fault::IsolationLevel) -> Self {
        Self {
            checks,
            detected_isolation,
        }
    }

    /// Returns `true` when no check reported [`DoctorStatus::Fail`].
    #[must_use]
    pub fn is_healthy(&self) -> bool {
        !self
            .checks
            .iter()
            .any(|check| matches!(check.status, DoctorStatus::Fail))
    }
}

/// Combined relation and advisory lock snapshot queried from `pg_locks` in one round-trip.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LockSnapshot {
    /// Relation-level locks currently held or awaited by the backend.
    pub relations: Vec<dependence::RelationLock>,
    /// Advisory locks currently held or awaited by the backend.
    pub advisory: Vec<dependence::AdvisoryLock>,
}

impl LockSnapshot {
    /// Creates a [`LockSnapshot`] from relation and advisory lock vectors.
    #[must_use]
    pub const fn new(
        relations: Vec<dependence::RelationLock>,
        advisory: Vec<dependence::AdvisoryLock>,
    ) -> Self {
        Self {
            relations,
            advisory,
        }
    }
}

/// Abstract out-of-band PostgreSQL control plane used by [`crate::broker::SimBroker`].
pub trait ControlBackend: Send + Sync {
    /// Runs deterministic environment and privilege preflight checks.
    fn doctor(&self) -> BoxFuture<'_, Result<DoctorReport, error::ProxyError>>;

    /// Queries `pg_blocking_pids(pid)` for backends currently blocking `pid`.
    fn blocking_pids(
        &self,
        pid: cancel::BackendPid,
    ) -> BoxFuture<'_, Result<Vec<cancel::BackendPid>, error::ProxyError>>;

    /// Queries `pg_locks` for both relation-level and advisory locks currently held or awaited by
    /// `pid`.
    ///
    /// This data is strictly DPOR independence metadata. `pg_blocking_pids(pid)` remains the sole
    /// wait and deadlock detector because locks acquired by released savepoint subtransactions can
    /// disappear from `pg_locks`.
    fn step_locks(
        &self,
        pid: cancel::BackendPid,
    ) -> BoxFuture<'_, Result<LockSnapshot, error::ProxyError>>;

    /// Calls `pg_terminate_backend(pid)` and waits until `pid` disappears from `pg_stat_activity`.
    fn terminate_and_wait(
        &self,
        pid: cancel::BackendPid,
        timeout: Duration,
        poll_interval: Duration,
    ) -> BoxFuture<'_, Result<(), error::ProxyError>>;

    /// Executes SQL reset statements on the autocommit control connection.
    fn reset_sql<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<(), error::ProxyError>>;

    /// Installs or updates the `pgsim_clock` virtual time functions to return `now`.
    fn sync_virtual_clock(
        &self,
        now: clock::SimTimestamp,
    ) -> BoxFuture<'_, Result<(), error::ProxyError>>;
}

/// SQL `pg_locks.locktype` exclusion list shared across step-lock queries.
const IGNORED_PG_LOCKTYPES_SQL: &str = "\
    'virtualxid', \
    'transactionid', \
    'tuple', \
    'page', \
    'extend', \
    'spectoken', \
    'frozenid'";

/// Live PostgreSQL control connection tagged with `application_name=pgsim-control`.
pub struct ControlPg {
    client: tokio_postgres::Client,
}

impl fmt::Debug for ControlPg {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ControlPg")
            .field("is_closed", &self.client.is_closed())
            .finish()
    }
}

/// Opens a direct PostgreSQL `tokio_postgres::Client` honoring `upstream_tls` without forcing
/// `application_name=pgsim-control`, spawning a detached driver task for the connection.
///
/// # Errors
///
/// Returns [`error::ProxyError::Postgres`] if connecting fails.
pub async fn connect_pg_client(
    upstream: &config::UpstreamEndpoint,
    upstream_tls: &tls::UpstreamTls,
) -> Result<tokio_postgres::Client, error::ProxyError> {
    match upstream_tls {
        tls::UpstreamTls::Disabled => {
            let url = upstream.to_string();
            let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
            tokio::spawn(async move {
                let _ = connection.await;
            });

            Ok(client)
        }
        #[cfg(feature = "tls")]
        tls::UpstreamTls::Enabled(cfg) => {
            let url = upstream.with_query_param("sslmode", "require").to_string();
            let (client, connection) = tokio_postgres::connect(&url, cfg.pg_connector()).await?;
            tokio::spawn(async move {
                let _ = connection.await;
            });

            Ok(client)
        }
    }
}

impl ControlPg {
    /// Connects to `upstream` with `application_name=pgsim-control` in plaintext autocommit mode.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Postgres`] if connecting fails.
    pub async fn connect(upstream: &config::UpstreamEndpoint) -> Result<Self, error::ProxyError> {
        Self::connect_with_tls(upstream, &tls::UpstreamTls::Disabled).await
    }

    /// Connects to `upstream` with `application_name=pgsim-control` in autocommit mode using the
    /// configured [`tls::UpstreamTls`] policy.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Postgres`] if connecting or TLS negotiation fails.
    pub async fn connect_with_tls(
        upstream: &config::UpstreamEndpoint,
        upstream_tls: &tls::UpstreamTls,
    ) -> Result<Self, error::ProxyError> {
        let control_ep = upstream.with_application_name(config::CONTROL_APPLICATION_NAME);
        let client = connect_pg_client(&control_ep, upstream_tls).await?;

        Ok(Self { client })
    }

    /// Returns a reference to the underlying `tokio_postgres::Client`.
    #[must_use]
    pub const fn client(&self) -> &tokio_postgres::Client {
        &self.client
    }

    fn parse_pg_duration_ms(raw: &str) -> Option<u64> {
        let trimmed = raw.trim();

        if let Some(v) = trimmed.strip_suffix("ms") {
            return v.trim().parse::<u64>().ok();
        }

        if let Some(v) = trimmed.strip_suffix("us") {
            return v.trim().parse::<u64>().ok().map(|us| us / 1000);
        }

        if let Some(v) = trimmed.strip_suffix("min") {
            return v
                .trim()
                .parse::<u64>()
                .ok()
                .and_then(|m| m.checked_mul(60_000));
        }

        if let Some(v) = trimmed.strip_suffix('s') {
            return v
                .trim()
                .parse::<u64>()
                .ok()
                .and_then(|s| s.checked_mul(1000));
        }

        trimmed.parse::<u64>().ok()
    }

    fn parse_isolation(raw: &str) -> Option<fault::IsolationLevel> {
        raw.parse::<fault::IsolationLevel>().ok()
    }

    async fn show_setting(&self, name: &str) -> Result<String, error::ProxyError> {
        let query = format!("SHOW {name}");
        let row = self.client.query_one(&query, &[]).await?;
        let value: String = row.get(0);

        Ok(value)
    }

    async fn show_check(
        &self,
        name: &str,
        expected: &str,
        matches_expected: impl FnOnce(&str) -> bool,
    ) -> Result<DoctorCheck, error::ProxyError> {
        let value = self.show_setting(name).await?;
        let status = if matches_expected(&value) {
            DoctorStatus::Pass
        } else {
            DoctorStatus::Warn
        };

        Ok(DoctorCheck {
            name: name.to_owned(),
            status,
            detail: format!("{name}={value} (recommended: {expected})"),
        })
    }

    async fn check_stat_activity(&self) -> DoctorCheck {
        let visibility = self
            .client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = pg_backend_pid()), \
                        COALESCE(array_length(pg_blocking_pids(pg_backend_pid()), 1), 0)::int4",
                &[],
            )
            .await;

        match visibility {
            Ok(row) => {
                let sees_self: bool = row.get(0);
                DoctorCheck {
                    name: "pg_stat_activity_and_blocking_pids".to_owned(),
                    status: if sees_self {
                        DoctorStatus::Pass
                    } else {
                        DoctorStatus::Fail
                    },
                    detail: if sees_self {
                        "visible and pg_blocking_pids() callable".to_owned()
                    } else {
                        "pg_stat_activity did not return current control backend".to_owned()
                    },
                }
            }
            Err(err) => DoctorCheck {
                name: "pg_stat_activity_and_blocking_pids".to_owned(),
                status: DoctorStatus::Fail,
                detail: err.to_string(),
            },
        }
    }

    async fn run_doctor(&self) -> Result<DoctorReport, error::ProxyError> {
        let deadlock_rec = format!(
            "{}ms..={}ms",
            config::RECOMMENDED_DEADLOCK_TIMEOUT_MIN_MS,
            config::RECOMMENDED_DEADLOCK_TIMEOUT_MAX_MS
        );
        let checks_head = [
            self.show_check("autovacuum", "off", |v| v.eq_ignore_ascii_case("off"))
                .await?,
            self.show_check("max_parallel_workers_per_gather", "0", |v| v.trim() == "0")
                .await?,
            self.show_check("deadlock_timeout", &deadlock_rec, |v| {
                Self::parse_pg_duration_ms(v).is_some_and(|ms| {
                    (config::RECOMMENDED_DEADLOCK_TIMEOUT_MIN_MS
                        ..=config::RECOMMENDED_DEADLOCK_TIMEOUT_MAX_MS)
                        .contains(&ms)
                })
            })
            .await?,
        ];

        let isolation_raw = self.show_setting("transaction_isolation").await?;
        let mut checks = Vec::from(checks_head);
        let detected_isolation = match Self::parse_isolation(&isolation_raw) {
            Some(level) => {
                checks.push(DoctorCheck {
                    name: "transaction_isolation".to_owned(),
                    status: DoctorStatus::Pass,
                    detail: format!("transaction_isolation={isolation_raw}"),
                });
                level
            }
            None => {
                checks.push(DoctorCheck {
                    name: "transaction_isolation".to_owned(),
                    status: DoctorStatus::Warn,
                    detail: format!(
                        "transaction_isolation={isolation_raw} (unrecognized; defaulting to read committed for fault gating)"
                    ),
                });
                fault::IsolationLevel::ReadCommitted
            }
        };
        checks.push(self.check_stat_activity().await);

        Ok(DoctorReport {
            checks,
            detected_isolation,
        })
    }

    async fn query_blocking_pids(
        &self,
        pid: cancel::BackendPid,
    ) -> Result<Vec<cancel::BackendPid>, error::ProxyError> {
        let rows = self
            .client
            .query("SELECT unnest(pg_blocking_pids($1))::int4", &[&pid.0])
            .await?;

        let pids = rows
            .into_iter()
            .map(|row| cancel::BackendPid(row.get::<_, i32>(0)))
            .collect();

        Ok(pids)
    }

    async fn query_step_locks(
        &self,
        pid: cancel::BackendPid,
    ) -> Result<LockSnapshot, error::ProxyError> {
        let sql = format!(
            "SELECT \
                 locktype, \
                 CASE WHEN locktype = 'relation' THEN relation::oid::int8 END, \
                 CASE WHEN locktype = 'advisory' THEN classid::oid::int8 END, \
                 CASE WHEN locktype = 'advisory' THEN objid::oid::int8 END, \
                 CASE WHEN locktype = 'advisory' THEN objsubid END, \
                 mode, \
                 granted \
             FROM pg_locks \
             WHERE pid = $1 \
               AND locktype NOT IN ({IGNORED_PG_LOCKTYPES_SQL})"
        );
        let rows = self.client.query(&sql, &[&pid.0]).await?;

        let mut relations = Vec::new();
        let mut advisory = Vec::new();

        for row in rows {
            let locktype: String = row.get(0);

            match locktype.as_str() {
                "relation" => {
                    let raw_oid: Option<i64> = row.get(1);
                    let mode_name: String = row.get(5);
                    let granted: bool = row.get(6);

                    relations.push(Self::decode_relation_lock(
                        pid, raw_oid, &mode_name, granted,
                    )?);
                }
                "advisory" => advisory.push(Self::parse_advisory_lock_row(pid, &row)?),
                _ => {
                    tracing::debug!(
                        pid = %pid,
                        locktype = %locktype,
                        "unsupported PostgreSQL locktype held or awaited; \
                         refusing precise footprint"
                    );
                    return Err(error::ProxyError::UnsupportedLockType { locktype });
                }
            }
        }

        Ok(LockSnapshot::new(relations, advisory))
    }

    const fn parse_grant_state(granted: bool) -> dependence::LockGrantState {
        if granted {
            dependence::LockGrantState::Granted
        } else {
            dependence::LockGrantState::Waiting
        }
    }

    fn decode_relation_lock(
        pid: cancel::BackendPid,
        raw_oid: Option<i64>,
        mode_name: &str,
        granted: bool,
    ) -> Result<dependence::RelationLock, error::ProxyError> {
        let Some(raw_oid) = raw_oid else {
            tracing::debug!(pid = %pid, "pg_locks relation row missing relation OID");
            return Err(error::ProxyError::InvalidLockRow {
                detail: "relation row missing relation OID",
            });
        };
        let oid = u32::try_from(raw_oid).map_err(|_| error::ProxyError::InvalidLockRow {
            detail: "relation OID out of u32 range",
        })?;
        let Some(mode) = dependence::PgLockMode::from_pg_name(mode_name) else {
            tracing::warn!(
                pid = %pid,
                mode = %mode_name,
                "unknown pg_locks relation lock mode; refusing to drop lock silently"
            );
            return Err(error::ProxyError::InvalidLockMode {
                kind: error::LockKind::Relation,
                mode: mode_name.to_owned(),
            });
        };

        Ok(dependence::RelationLock {
            relation: dependence::RelationOid(oid),
            mode,
            grant: Self::parse_grant_state(granted),
        })
    }

    fn parse_advisory_lock_row(
        pid: cancel::BackendPid,
        row: &tokio_postgres::Row,
    ) -> Result<dependence::AdvisoryLock, error::ProxyError> {
        let raw_classid: Option<i64> = row.get(2);
        let raw_objid: Option<i64> = row.get(3);
        let raw_objsubid: Option<i16> = row.get(4);
        let (Some(raw_classid), Some(raw_objid), Some(objsubid)) =
            (raw_classid, raw_objid, raw_objsubid)
        else {
            tracing::debug!(pid = %pid, "pg_locks advisory row missing key fields");
            return Err(error::ProxyError::InvalidLockRow {
                detail: "advisory row missing key fields",
            });
        };
        let classid =
            u32::try_from(raw_classid).map_err(|_| error::ProxyError::InvalidLockRow {
                detail: "advisory classid out of u32 range",
            })?;
        let objid = u32::try_from(raw_objid).map_err(|_| error::ProxyError::InvalidLockRow {
            detail: "advisory objid out of u32 range",
        })?;

        if !matches!(objsubid, 1 | 2) {
            tracing::warn!(
                pid = %pid,
                objsubid,
                "unexpected pg_locks advisory objsubid; refusing precise footprint"
            );
            return Err(error::ProxyError::InvalidLockRow {
                detail: "unexpected advisory objsubid",
            });
        }

        let mode_name: String = row.get(5);
        let Some(mode) = dependence::AdvisoryLockMode::from_pg_name(&mode_name) else {
            tracing::warn!(
                pid = %pid,
                mode = %mode_name,
                "unexpected pg_locks advisory lock mode; refusing precise footprint"
            );
            return Err(error::ProxyError::InvalidLockMode {
                kind: error::LockKind::Advisory,
                mode: mode_name,
            });
        };
        let key = dependence::AdvisoryLockKey::from_pg_locks(classid, objid, objsubid)?;
        let grant = Self::parse_grant_state(row.get(6));

        Ok(dependence::AdvisoryLock { key, mode, grant })
    }

    async fn terminate_and_wait_loop<Term, TermFut, Alive, AliveFut>(
        pid: cancel::BackendPid,
        timeout: Duration,
        poll_interval: Duration,
        mut terminate: Term,
        mut is_alive: Alive,
    ) -> Result<(), error::ProxyError>
    where
        Term: FnMut() -> TermFut,
        TermFut: std::future::Future<Output = Result<(), error::ProxyError>>,
        Alive: FnMut() -> AliveFut,
        AliveFut: std::future::Future<Output = Result<bool, error::ProxyError>>,
    {
        let deadline = Instant::now() + timeout;

        loop {
            terminate().await?;

            if !is_alive().await? {
                return Ok(());
            }

            if Instant::now() >= deadline {
                return Err(error::ProxyError::TeardownTimeout { pid, timeout });
            }

            sleep(poll_interval).await;
        }
    }

    async fn run_terminate_and_wait(
        &self,
        pid: cancel::BackendPid,
        timeout: Duration,
        poll_interval: Duration,
    ) -> Result<(), error::ProxyError> {
        Self::terminate_and_wait_loop(
            pid,
            timeout,
            poll_interval,
            || async {
                let _ = self
                    .client
                    .query("SELECT pg_terminate_backend($1)", &[&pid.0])
                    .await?;
                Ok(())
            },
            || async {
                let row = self
                    .client
                    .query_one(
                        "SELECT EXISTS(SELECT 1 FROM pg_stat_activity WHERE pid = $1)",
                        &[&pid.0],
                    )
                    .await?;
                Ok(row.get(0))
            },
        )
        .await
    }

    async fn run_reset_sql(&self, sql: &str) -> Result<(), error::ProxyError> {
        self.client.batch_execute(sql).await?;

        Ok(())
    }

    async fn run_sync_virtual_clock(
        &self,
        now: clock::SimTimestamp,
    ) -> Result<(), error::ProxyError> {
        let lit = now.to_pg_timestamptz_literal();
        let sql = format!(
            "CREATE SCHEMA IF NOT EXISTS pgsim_clock;\
             CREATE OR REPLACE FUNCTION pgsim_clock.now() \
             RETURNS TIMESTAMPTZ LANGUAGE SQL STABLE AS $$ SELECT TIMESTAMPTZ '{lit}' $$;\
             CREATE OR REPLACE FUNCTION pgsim_clock.clock_timestamp() \
             RETURNS TIMESTAMPTZ LANGUAGE SQL VOLATILE AS $$ SELECT TIMESTAMPTZ '{lit}' $$;"
        );

        self.client.batch_execute(&sql).await?;

        Ok(())
    }
}

impl ControlBackend for ControlPg {
    fn doctor(&self) -> BoxFuture<'_, Result<DoctorReport, error::ProxyError>> {
        Box::pin(self.run_doctor())
    }

    fn blocking_pids(
        &self,
        pid: cancel::BackendPid,
    ) -> BoxFuture<'_, Result<Vec<cancel::BackendPid>, error::ProxyError>> {
        Box::pin(self.query_blocking_pids(pid))
    }

    fn step_locks(
        &self,
        pid: cancel::BackendPid,
    ) -> BoxFuture<'_, Result<LockSnapshot, error::ProxyError>> {
        Box::pin(self.query_step_locks(pid))
    }

    fn terminate_and_wait(
        &self,
        pid: cancel::BackendPid,
        timeout: Duration,
        poll_interval: Duration,
    ) -> BoxFuture<'_, Result<(), error::ProxyError>> {
        Box::pin(self.run_terminate_and_wait(pid, timeout, poll_interval))
    }

    fn reset_sql<'a>(&'a self, sql: &'a str) -> BoxFuture<'a, Result<(), error::ProxyError>> {
        Box::pin(self.run_reset_sql(sql))
    }

    fn sync_virtual_clock(
        &self,
        now: clock::SimTimestamp,
    ) -> BoxFuture<'_, Result<(), error::ProxyError>> {
        Box::pin(self.run_sync_virtual_clock(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_pg_durations_and_isolation() {
        assert_eq!(ControlPg::parse_pg_duration_ms("30ms"), Some(30));
        assert_eq!(ControlPg::parse_pg_duration_ms("1s"), Some(1000));
        assert_eq!(ControlPg::parse_pg_duration_ms("5000us"), Some(5));
        assert_eq!(ControlPg::parse_pg_duration_ms("1min"), Some(60_000));
        assert_eq!(
            ControlPg::parse_isolation("REPEATABLE READ"),
            Some(fault::IsolationLevel::RepeatableRead)
        );
        assert_eq!(
            ControlPg::parse_isolation("serializable"),
            Some(fault::IsolationLevel::Serializable)
        );
        assert_eq!(ControlPg::parse_isolation("bogus isolation"), None);
    }

    #[tokio::test]
    async fn terminate_and_wait_retries_terminate_until_backend_exits() {
        let pid = cancel::BackendPid(42);
        let mut terminate_calls = 0usize;
        let mut alive_calls = 0usize;

        ControlPg::terminate_and_wait_loop(
            pid,
            Duration::from_secs(1),
            Duration::from_millis(1),
            || {
                terminate_calls += 1;
                async { Ok(()) }
            },
            || {
                alive_calls += 1;
                let still_alive = alive_calls < 3;
                async move { Ok(still_alive) }
            },
        )
        .await
        .unwrap();

        assert_eq!(terminate_calls, 3);
        assert_eq!(alive_calls, 3);
    }
}
