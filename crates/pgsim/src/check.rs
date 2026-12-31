//! High-level invariant check context, verdict errors, and worker-error handling.

use std::{fmt, future::Future, ops::RangeInclusive};

use pgsim_core::error as core_error;
use pgsim_proxy::{config as proxy_config, tls};
use thiserror::Error;

use crate::{error, sim, sweep};

/// Error returned by a high-level invariant check closure.
///
/// Distinguishes domain invariant violations ([`Self::Violated`]) from infrastructure, SQL, or
/// decoding failures ([`Self::Sim`]) that abort the run immediately.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum CheckError {
    /// A scenario invariant was violated.
    #[error("{0}")]
    Violated(String),
    /// An infrastructure, SQL, decoding, or simulation error aborted checking.
    #[error(transparent)]
    Sim(#[from] error::SimError),
}

#[cfg(feature = "tokio-postgres")]
impl From<tokio_postgres::Error> for CheckError {
    fn from(err: tokio_postgres::Error) -> Self {
        Self::Sim(error::SimError::Postgres(err))
    }
}

impl From<core_error::CoreError> for CheckError {
    fn from(err: core_error::CoreError) -> Self {
        Self::Sim(error::SimError::Core(err))
    }
}

impl From<pgsim_proxy::error::ProxyError> for CheckError {
    fn from(err: pgsim_proxy::error::ProxyError) -> Self {
        Self::Sim(error::SimError::Proxy(err))
    }
}

impl From<std::io::Error> for CheckError {
    fn from(err: std::io::Error) -> Self {
        Self::Sim(error::SimError::Io(err))
    }
}

impl From<error::BoxError> for CheckError {
    fn from(err: error::BoxError) -> Self {
        Self::Sim(error::SimError::Check(err))
    }
}

/// Result alias returned by high-level `check()` invariant closures.
///
/// Returning `Ok(())` indicates the invariant held; returning `Err(CheckError::Violated(_))`
/// records a violation, while `Err(CheckError::Sim(_))` aborts the run immediately.
pub type CheckResult = Result<(), CheckError>;

/// Controls how high-level scenario runners handle workers that returned `Err`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WorkerErrors {
    /// Treat the first worker error as an immediate failure.
    #[default]
    Fail,
    /// Allow worker errors to pass through to the invariant closure or caller outcome.
    Allow,
}

/// Context passed to high-level `check()` invariant closures with access to the completed
/// [`sim::SimOutcome`] and direct upstream PostgreSQL helpers.
#[cfg_attr(feature = "tokio-postgres", doc = "")]
#[cfg_attr(
    feature = "tokio-postgres",
    doc = "The query helpers ([`Self::query_one`], [`Self::query_opt`], [`Self::query_all`], [`Self::query_scalar`], [`Self::query_scalar_with`], [`Self::query_scalar_opt`], [`Self::query_scalar_opt_with`]) lazily cache a single direct upstream connection honoring the scenario's [`tls::UpstreamTls`] policy, shared across clones of this context. If a cached connection is already closed, the next call reconnects; if an in-flight query fails because the connection closed, that call returns an error once and evicts the handle so the *next* call reconnects (it does not transparently retry). Use [`Self::connect`] when a fresh, independent connection is needed."
)]
#[derive(Clone)]
pub struct CheckContext {
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
    upstream_tls: tls::UpstreamTls,
    #[cfg(feature = "tokio-postgres")]
    client: std::sync::Arc<tokio::sync::Mutex<Option<tokio_postgres::Client>>>,
}

impl fmt::Debug for CheckContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckContext")
            .field("outcome", &self.outcome)
            .field("upstream", &self.upstream.redacted_url())
            .field("upstream_tls", &self.upstream_tls)
            .finish()
    }
}

impl CheckContext {
    /// Constructs a [`CheckContext`] wrapping `outcome`, the upstream endpoint, and its TLS
    /// policy.
    #[must_use]
    pub(crate) fn new(
        outcome: sim::SimOutcome,
        upstream: proxy_config::UpstreamEndpoint,
        upstream_tls: tls::UpstreamTls,
    ) -> Self {
        Self {
            outcome,
            upstream,
            upstream_tls,
            #[cfg(feature = "tokio-postgres")]
            client: std::sync::Arc::new(tokio::sync::Mutex::new(None)),
        }
    }

    /// Returns the completed simulation outcome for the evaluated run.
    #[must_use]
    pub const fn outcome(&self) -> &sim::SimOutcome {
        &self.outcome
    }

    /// Returns the upstream PostgreSQL connection URL bypassing the simulation proxy.
    #[must_use]
    pub fn upstream_url(&self) -> String {
        self.upstream.to_string()
    }

    /// Reports a domain invariant violation with `message`.
    ///
    /// # Errors
    ///
    /// Always returns [`CheckError::Violated`].
    pub fn fail(&self, message: impl Into<String>) -> CheckResult {
        Err(CheckError::Violated(message.into()))
    }

    /// Ensures `actual == expected`, returning [`CheckError::Violated`] otherwise.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Violated`] if `actual != expected`.
    pub fn ensure_eq<T: PartialEq + fmt::Debug>(
        &self,
        actual: T,
        expected: T,
        context: impl Into<String>,
    ) -> CheckResult {
        if actual == expected {
            return Ok(());
        }

        Err(CheckError::Violated(format!(
            "{}: expected {expected:?}, got {actual:?}",
            context.into()
        )))
    }

    /// Ensures `actual != unexpected`, returning [`CheckError::Violated`] otherwise.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Violated`] if `actual == unexpected`.
    pub fn ensure_ne<T: PartialEq + fmt::Debug>(
        &self,
        actual: T,
        unexpected: T,
        context: impl Into<String>,
    ) -> CheckResult {
        if actual != unexpected {
            return Ok(());
        }

        Err(CheckError::Violated(format!(
            "{}: unexpected value {actual:?}",
            context.into()
        )))
    }

    /// Ensures `actual >= min`, returning [`CheckError::Violated`] otherwise.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Violated`] if `!(actual >= min)`.
    pub fn ensure_at_least<T: PartialOrd + fmt::Debug>(
        &self,
        actual: T,
        min: T,
        context: impl Into<String>,
    ) -> CheckResult {
        if actual >= min {
            return Ok(());
        }

        Err(CheckError::Violated(format!(
            "{}: expected at least {min:?}, got {actual:?}",
            context.into()
        )))
    }

    /// Ensures `actual <= max`, returning [`CheckError::Violated`] otherwise.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Violated`] if `!(actual <= max)`.
    pub fn ensure_at_most<T: PartialOrd + fmt::Debug>(
        &self,
        actual: T,
        max: T,
        context: impl Into<String>,
    ) -> CheckResult {
        if actual <= max {
            return Ok(());
        }

        Err(CheckError::Violated(format!(
            "{}: expected at most {max:?}, got {actual:?}",
            context.into()
        )))
    }

    /// Ensures `actual` falls within the inclusive `range`, returning [`CheckError::Violated`]
    /// otherwise.
    ///
    /// # Errors
    ///
    /// Returns [`CheckError::Violated`] if `!range.contains(&actual)` (including `NaN` or empty
    /// reversed ranges).
    pub fn ensure_in_range<T: PartialOrd + fmt::Debug>(
        &self,
        actual: T,
        range: RangeInclusive<T>,
        context: impl Into<String>,
    ) -> CheckResult {
        if range.contains(&actual) {
            return Ok(());
        }

        Err(CheckError::Violated(format!(
            "{}: expected value in {range:?}, got {actual:?}",
            context.into()
        )))
    }

    /// Opens a fresh direct `tokio-postgres` client to the upstream database (bypassing the
    /// proxy) honoring the scenario's [`tls::UpstreamTls`] policy, and spawns a detached
    /// background I/O driver task.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if connecting or TLS negotiation fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn connect(&self) -> Result<tokio_postgres::Client, error::SimError> {
        let client =
            pgsim_proxy::pg_control::connect_pg_client(&self.upstream, &self.upstream_tls).await?;

        Ok(client)
    }

    /// Runs a cached-connection query operation, connecting lazily, clearing closed handles before
    /// reconnect, and evicting the handle if the query fails due to connection closure.
    #[cfg(feature = "tokio-postgres")]
    async fn exec_cached<O: CachedQueryOp>(
        &self,
        op: O,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<O::Output, error::SimError> {
        let mut guard = self.client.lock().await;

        let res = match guard.as_ref() {
            Some(client) if !client.is_closed() => op.exec(client, sql, params).await,
            _ => {
                *guard = None;
                let client = guard.insert(self.connect().await?);
                op.exec(client, sql, params).await
            }
        };

        match res {
            Ok(value) => Ok(value),
            Err(err) => {
                if should_evict_client(&err, guard.as_ref()) {
                    *guard = None;
                }

                Err(error::SimError::from(err))
            }
        }
    }

    /// Executes `sql` against the cached direct upstream connection honoring [`tls::UpstreamTls`]
    /// (opening one lazily and reconnecting if closed), returning its single row.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting or querying fails, or if the query
    /// does not return exactly one row.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_one(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<tokio_postgres::Row, error::SimError> {
        self.exec_cached(QueryOne, sql, params).await
    }

    /// Executes `sql` against the cached direct upstream connection honoring [`tls::UpstreamTls`]
    /// (opening one lazily and reconnecting if closed), returning `None` if no rows were returned.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting or querying fails, or if the query
    /// returns more than one row.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_opt(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Option<tokio_postgres::Row>, error::SimError> {
        self.exec_cached(QueryOpt, sql, params).await
    }

    /// Executes `sql` against the cached direct upstream connection honoring [`tls::UpstreamTls`]
    /// (opening one lazily and reconnecting if closed), returning all rows.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting or querying fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_all(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Vec<tokio_postgres::Row>, error::SimError> {
        self.exec_cached(QueryAll, sql, params).await
    }

    /// Executes `sql` against the cached direct upstream connection honoring [`tls::UpstreamTls`]
    /// and decodes the first column of the single returned row as `T`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting, querying, or column decoding fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_scalar<T>(&self, sql: &str) -> Result<T, error::SimError>
    where
        T: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        self.query_scalar_with(sql, &[]).await
    }

    /// Executes parameterized `sql` against the cached direct upstream connection honoring
    /// [`tls::UpstreamTls`] and decodes the first column of the single returned row as `T`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting, querying, or column decoding fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_scalar_with<T>(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<T, error::SimError>
    where
        T: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        let row = self.query_one(sql, params).await?;

        Ok(row.try_get(0)?)
    }

    /// Executes `sql` against the cached direct upstream connection honoring [`tls::UpstreamTls`],
    /// returning `None` when no row is returned or decoding the first column as `T` otherwise.
    ///
    /// To accept a SQL `NULL` value in a returned row without failing decoding, pass `T = Option<U>`
    /// (which returns `Ok(Some(None))`).
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting, querying, or column decoding fails,
    /// or if the query returns more than one row.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_scalar_opt<T>(&self, sql: &str) -> Result<Option<T>, error::SimError>
    where
        T: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        self.query_scalar_opt_with(sql, &[]).await
    }

    /// Executes parameterized `sql` against the cached direct upstream connection honoring
    /// [`tls::UpstreamTls`], returning `None` when no row is returned or decoding the first column
    /// as `T` otherwise.
    ///
    /// To accept a SQL `NULL` value in a returned row without failing decoding, pass `T = Option<U>`
    /// (which returns `Ok(Some(None))`).
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting, querying, or column decoding fails,
    /// or if the query returns more than one row.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_scalar_opt_with<T>(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<Option<T>, error::SimError>
    where
        T: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        let row = self.query_opt(sql, params).await?;

        row.map(|r| r.try_get(0)).transpose().map_err(Into::into)
    }
}

/// Returns `true` when a `tokio-postgres` error or handle state indicates the cached connection
/// is closed or fatally terminated and should be evicted before the next call.
#[cfg(feature = "tokio-postgres")]
fn should_evict_client(
    err: &tokio_postgres::Error,
    client: Option<&tokio_postgres::Client>,
) -> bool {
    err.is_closed()
        || client.is_some_and(tokio_postgres::Client::is_closed)
        || err.code().is_some_and(|code| {
            matches!(
                *code,
                tokio_postgres::error::SqlState::ADMIN_SHUTDOWN
                    | tokio_postgres::error::SqlState::CRASH_SHUTDOWN
                    | tokio_postgres::error::SqlState::CANNOT_CONNECT_NOW
            ) || code.code().starts_with("08")
        })
}

/// Dispatch trait unifying cached-connection query methods while preserving `Send` futures.
#[cfg(feature = "tokio-postgres")]
trait CachedQueryOp: Send {
    /// Result value returned by the `tokio-postgres` query method.
    type Output;

    /// Executes the underlying `tokio-postgres` query on `client`.
    fn exec<'a>(
        self,
        client: &'a tokio_postgres::Client,
        sql: &'a str,
        params: &'a [&'a (dyn tokio_postgres::types::ToSql + Sync)],
    ) -> impl Future<Output = Result<Self::Output, tokio_postgres::Error>> + Send + 'a;
}

/// Cached-connection adapter for [`tokio_postgres::Client::query_one`].
#[cfg(feature = "tokio-postgres")]
struct QueryOne;

#[cfg(feature = "tokio-postgres")]
impl CachedQueryOp for QueryOne {
    type Output = tokio_postgres::Row;

    fn exec<'a>(
        self,
        client: &'a tokio_postgres::Client,
        sql: &'a str,
        params: &'a [&'a (dyn tokio_postgres::types::ToSql + Sync)],
    ) -> impl Future<Output = Result<Self::Output, tokio_postgres::Error>> + Send + 'a {
        client.query_one(sql, params)
    }
}

/// Cached-connection adapter for [`tokio_postgres::Client::query_opt`].
#[cfg(feature = "tokio-postgres")]
struct QueryOpt;

#[cfg(feature = "tokio-postgres")]
impl CachedQueryOp for QueryOpt {
    type Output = Option<tokio_postgres::Row>;

    fn exec<'a>(
        self,
        client: &'a tokio_postgres::Client,
        sql: &'a str,
        params: &'a [&'a (dyn tokio_postgres::types::ToSql + Sync)],
    ) -> impl Future<Output = Result<Self::Output, tokio_postgres::Error>> + Send + 'a {
        client.query_opt(sql, params)
    }
}

/// Cached-connection adapter for [`tokio_postgres::Client::query`].
#[cfg(feature = "tokio-postgres")]
struct QueryAll;

#[cfg(feature = "tokio-postgres")]
impl CachedQueryOp for QueryAll {
    type Output = Vec<tokio_postgres::Row>;

    fn exec<'a>(
        self,
        client: &'a tokio_postgres::Client,
        sql: &'a str,
        params: &'a [&'a (dyn tokio_postgres::types::ToSql + Sync)],
    ) -> impl Future<Output = Result<Self::Output, tokio_postgres::Error>> + Send + 'a {
        client.query(sql, params)
    }
}

/// Conversion implemented for return values accepted by low-level invariant helpers.
pub trait IntoInvariant {
    /// Converts this value into either an invariant verdict or a fatal [`error::SimError`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError`] when the check closure itself failed due to an infrastructure,
    /// SQL, or decoding error.
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError>;
}

impl IntoInvariant for sweep::InvariantStatus {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        Ok(self)
    }
}

impl IntoInvariant for CheckResult {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        match self {
            Ok(()) => Ok(sweep::InvariantStatus::Held),
            Err(CheckError::Violated(reason)) => Ok(sweep::InvariantStatus::Violated(reason)),
            Err(CheckError::Sim(sim_err)) => Err(sim_err),
        }
    }
}

impl IntoInvariant for Result<(), error::SimError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        self.map(|()| sweep::InvariantStatus::Held)
    }
}

impl IntoInvariant for Result<sweep::InvariantStatus, error::SimError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        self
    }
}

impl IntoInvariant for Result<(), error::BoxError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        self.map(|()| sweep::InvariantStatus::Held)
            .map_err(error::SimError::Check)
    }
}

impl IntoInvariant for Result<sweep::InvariantStatus, error::BoxError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, error::SimError> {
        self.map_err(error::SimError::Check)
    }
}

/// Evaluates `invariant` against `outcome`, short-circuiting on worker errors when
/// `worker_errors` is [`WorkerErrors::Fail`].
///
/// # Errors
///
/// Propagates any [`error::SimError`] wrapped in [`CheckError::Sim`].
pub(crate) async fn evaluate_check<Inv, InvFut>(
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
    upstream_tls: tls::UpstreamTls,
    worker_errors: WorkerErrors,
    invariant: &Inv,
) -> Result<sweep::InvariantStatus, error::SimError>
where
    Inv: Fn(CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = CheckResult> + Send,
{
    if let Some(status) = check_worker_errors(&outcome, worker_errors) {
        return Ok(status);
    }

    invariant(CheckContext::new(outcome, upstream, upstream_tls))
        .await
        .into_invariant()
}

/// Invokes `invariant` directly after worker-error checking has already succeeded.
///
/// # Errors
///
/// Propagates any [`error::SimError`] wrapped in [`CheckError::Sim`].
pub(crate) async fn invoke_check<Inv, InvFut>(
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
    upstream_tls: tls::UpstreamTls,
    invariant: &Inv,
) -> Result<sweep::InvariantStatus, error::SimError>
where
    Inv: Fn(CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = CheckResult> + Send,
{
    invariant(CheckContext::new(outcome, upstream, upstream_tls))
        .await
        .into_invariant()
}

/// Short-circuits with [`sweep::InvariantStatus::Violated`] when `worker_errors` is
/// [`WorkerErrors::Fail`] and at least one worker failed.
pub(crate) fn check_worker_errors(
    outcome: &sim::SimOutcome,
    worker_errors: WorkerErrors,
) -> Option<sweep::InvariantStatus> {
    if worker_errors == WorkerErrors::Fail
        && let Some((worker, err)) = outcome.failed_workers().next()
    {
        return Some(sweep::InvariantStatus::Violated(format!(
            "{worker} failed: {err}"
        )));
    }

    None
}

#[cfg(test)]
mod tests {
    use pgsim_core::{fault, ids, policy};

    use super::*;
    use crate::test_support;

    fn upstream() -> proxy_config::UpstreamEndpoint {
        proxy_config::UpstreamEndpoint::parse("postgres://postgres@127.0.0.1:5432/postgres")
            .unwrap()
    }

    #[test]
    fn check_context_debug_redacts_upstream_password() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let endpoint = proxy_config::UpstreamEndpoint::parse(
            "postgres://appuser:supersecret@127.0.0.1:5432/postgres",
        )
        .unwrap();
        let ctx = CheckContext::new(outcome, endpoint, tls::UpstreamTls::Disabled);
        let debug = format!("{ctx:?}");

        assert!(!debug.contains("supersecret"));
        assert!(debug.contains("***"));
    }

    #[test]
    fn check_context_ensure_helpers_and_fail() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let ctx = CheckContext::new(outcome, upstream(), tls::UpstreamTls::Disabled);

        assert!(ctx.ensure_eq(20, 20, "balance").is_ok());
        assert!(matches!(
            ctx.ensure_eq(10, 20, "balance"),
            Err(CheckError::Violated(msg)) if msg.contains("balance") && msg.contains("20") && msg.contains("10")
        ));

        assert!(ctx.ensure_ne(1, 2, "id").is_ok());
        assert!(matches!(
            ctx.ensure_ne(2, 2, "id"),
            Err(CheckError::Violated(msg)) if msg.contains("id") && msg.contains("2")
        ));

        assert!(ctx.ensure_at_least(1, 1, "on_call").is_ok());
        assert!(ctx.ensure_at_least(2, 1, "on_call").is_ok());
        assert!(matches!(
            ctx.ensure_at_least(0, 1, "on_call"),
            Err(CheckError::Violated(msg)) if msg.contains("on_call")
        ));

        assert!(ctx.ensure_at_most(3, 3, "retries").is_ok());
        assert!(ctx.ensure_at_most(2, 3, "retries").is_ok());
        assert!(matches!(
            ctx.ensure_at_most(4, 3, "retries"),
            Err(CheckError::Violated(msg)) if msg.contains("retries") && msg.contains('3') && msg.contains('4')
        ));

        assert!(ctx.ensure_in_range(2, 1..=3, "replicas").is_ok());
        assert!(ctx.ensure_in_range(1, 1..=3, "replicas").is_ok());
        assert!(ctx.ensure_in_range(3, 1..=3, "replicas").is_ok());
        assert!(matches!(
            ctx.ensure_in_range(0, 1..=3, "replicas"),
            Err(CheckError::Violated(msg)) if msg.contains("replicas") && msg.contains("1..=3") && msg.contains('0')
        ));
        assert!(matches!(
            ctx.ensure_in_range(f64::NAN, 0.0..=1.0, "ratio"),
            Err(CheckError::Violated(msg)) if msg.contains("ratio")
        ));

        assert!(matches!(
            ctx.fail("bad"),
            Err(CheckError::Violated(msg)) if msg == "bad"
        ));
    }

    #[tokio::test]
    async fn evaluate_check_respects_worker_errors() {
        let mut outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        outcome.worker_results.insert(
            ids::WorkerId(1),
            sim::WorkerResult::Failed("boom".to_owned()),
        );

        let failed = evaluate_check(
            outcome.clone(),
            upstream(),
            tls::UpstreamTls::Disabled,
            WorkerErrors::Fail,
            &|_ctx| async {
                panic!("closure must not run on WorkerErrors::Fail");
                #[allow(unreachable_code)]
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(
            failed,
            sweep::InvariantStatus::Violated("w1 failed: boom".to_owned())
        );

        let allowed = evaluate_check(
            outcome.clone(),
            upstream(),
            tls::UpstreamTls::Disabled,
            WorkerErrors::Allow,
            &|ctx: CheckContext| async move {
                assert!(!ctx.outcome().all_workers_ok());
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(allowed, sweep::InvariantStatus::Held);

        let check_err = evaluate_check(
            outcome,
            upstream(),
            tls::UpstreamTls::Disabled,
            WorkerErrors::Allow,
            &|_ctx| async { Err(CheckError::Sim(error::SimError::NoWorkersRegistered)) },
        )
        .await;
        assert!(matches!(
            check_err,
            Err(error::SimError::NoWorkersRegistered)
        ));
    }
}
