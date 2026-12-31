//! High-level invariant check context, verdict errors, and worker-error handling.

use std::{fmt, future::Future};

use pgsim_core::error as core_error;
use pgsim_proxy::config as proxy_config;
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
    doc = "The query helpers ([`Self::query_one`], [`Self::query_scalar`], [`Self::query_scalar_with`]) lazily cache a single direct `NoTls` upstream connection shared across clones of this context and reconnect automatically if that connection closes. Use [`Self::connect`] when a fresh, independent connection is needed."
)]
#[derive(Clone)]
pub struct CheckContext {
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
    #[cfg(feature = "tokio-postgres")]
    client: std::sync::Arc<tokio::sync::Mutex<Option<tokio_postgres::Client>>>,
}

impl fmt::Debug for CheckContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CheckContext")
            .field("outcome", &self.outcome)
            .field("upstream", &self.upstream.redacted_url())
            .finish()
    }
}

impl CheckContext {
    /// Constructs a [`CheckContext`] wrapping `outcome` and the upstream endpoint.
    #[must_use]
    pub(crate) fn new(outcome: sim::SimOutcome, upstream: proxy_config::UpstreamEndpoint) -> Self {
        Self {
            outcome,
            upstream,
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

    /// Opens a fresh direct `tokio-postgres` client to the upstream database (bypassing the
    /// proxy) and spawns a detached background I/O driver task using `tokio_postgres::NoTls`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting to PostgreSQL fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn connect(&self) -> Result<tokio_postgres::Client, error::SimError> {
        let url = self.upstream.to_string();
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(client)
    }

    /// Executes `sql` against the cached direct upstream `NoTls` connection (opening one lazily
    /// and reconnecting if closed), returning its single row.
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
        let mut guard = self.client.lock().await;

        let res = if let Some(client) = guard.as_ref().filter(|client| !client.is_closed()) {
            client.query_one(sql, params).await
        } else {
            let client = guard.insert(self.connect().await?);
            client.query_one(sql, params).await
        };

        match res {
            Ok(row) => Ok(row),
            Err(err) => {
                if err.is_closed() {
                    *guard = None;
                }

                Err(error::SimError::from(err))
            }
        }
    }

    /// Executes `sql` against the cached direct upstream `NoTls` connection and decodes the first
    /// column of the single returned row as `T`.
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

    /// Executes parameterized `sql` against the cached direct upstream `NoTls` connection and
    /// decodes the first column of the single returned row as `T`.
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
    worker_errors: WorkerErrors,
    invariant: &Inv,
) -> Result<sweep::InvariantStatus, error::SimError>
where
    Inv: Fn(CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = CheckResult> + Send,
{
    if worker_errors == WorkerErrors::Fail
        && let Some((worker, err)) = outcome.failed_workers().next()
    {
        return Ok(sweep::InvariantStatus::Violated(format!(
            "{worker} failed: {err}"
        )));
    }

    invariant(CheckContext::new(outcome, upstream))
        .await
        .into_invariant()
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
    fn check_context_ensure_helpers_and_fail() {
        let outcome = test_support::stub_outcome(
            policy::ExplorationMode::BoundedExhaustive,
            vec![ids::WorkerId(1)],
            fault::IsolationLevel::ReadCommitted,
            |_| {},
        );
        let ctx = CheckContext::new(outcome, upstream());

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
            WorkerErrors::Allow,
            &|ctx: CheckContext| async move {
                assert!(!ctx.outcome().all_workers_ok());
                Ok(())
            },
        )
        .await
        .unwrap();
        assert_eq!(allowed, sweep::InvariantStatus::Held);

        let check_err = evaluate_check(outcome, upstream(), WorkerErrors::Allow, &|_ctx| async {
            Err(CheckError::Sim(error::SimError::NoWorkersRegistered))
        })
        .await;
        assert!(matches!(
            check_err,
            Err(error::SimError::NoWorkersRegistered)
        ));
    }
}
