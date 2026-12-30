//! High-level invariant check context, verdict conversions, and worker-error handling.

use std::{fmt, future::Future};

use pgsim_proxy::config as proxy_config;

use crate::{sim, sweep};

/// Controls how high-level `check()` runners handle workers that returned `Err`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum WorkerErrorHandling {
    /// Treat the first worker error as an immediate [`sweep::InvariantStatus::Violated`] without
    /// invoking the user invariant closure.
    #[default]
    Fail,
    /// Invoke the user invariant closure even when one or more workers returned `Err`.
    Ignore,
}

/// Context passed to high-level `check()` invariant closures with access to the completed
/// [`sim::SimOutcome`] and direct upstream PostgreSQL helpers.
#[derive(Clone)]
pub struct CheckContext {
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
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
    pub(crate) const fn new(
        outcome: sim::SimOutcome,
        upstream: proxy_config::UpstreamEndpoint,
    ) -> Self {
        Self { outcome, upstream }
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

    /// Convenience helper returning [`sweep::InvariantStatus::Violated`] with `message`.
    #[must_use]
    pub fn violated(&self, message: impl Into<String>) -> sweep::InvariantStatus {
        sweep::InvariantStatus::violated(message)
    }

    /// Opens a direct `tokio-postgres` client to the upstream database (bypassing the proxy)
    /// and spawns a detached background I/O driver task using `tokio_postgres::NoTls`.
    ///
    /// Background driver errors occurring outside an active request are discarded because the
    /// spawned task handle is not retained. Callers requiring TLS, driver-error visibility, or
    /// connection reuse should connect directly using [`Self::upstream_url`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::SimError::Postgres`] if connecting to PostgreSQL fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn connect(&self) -> Result<tokio_postgres::Client, crate::error::SimError> {
        let url = self.upstream.to_string();
        let (client, connection) = tokio_postgres::connect(&url, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });

        Ok(client)
    }

    /// Connects to the upstream database (opening a fresh `NoTls` connection per call) and
    /// executes `sql`, returning its single row.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::SimError::Postgres`] if connecting or querying fails, or if the
    /// query does not return exactly one row.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_one(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> Result<tokio_postgres::Row, crate::error::SimError> {
        let client = self.connect().await?;

        Ok(client.query_one(sql, params).await?)
    }

    /// Connects to the upstream database (opening a fresh `NoTls` connection per call), executes
    /// `sql`, and decodes the first column of the single returned row as `T`.
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::SimError::Postgres`] if connecting, querying, or column decoding
    /// fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn query_scalar<T>(&self, sql: &str) -> Result<T, crate::error::SimError>
    where
        T: for<'a> tokio_postgres::types::FromSql<'a>,
    {
        let row = self.query_one(sql, &[]).await?;

        Ok(row.try_get(0)?)
    }
}

/// Conversion implemented for return values accepted by high-level `check()` invariant closures.
///
/// Use [`sweep::InvariantStatus`] directly for infallible verdicts, or
/// `Result<sweep::InvariantStatus, crate::error::SimError>` /
/// `Result<(), crate::error::SimError>` so infrastructure, SQL, or decoding errors abort with
/// `Err(SimError)` instead of being reported as concurrency invariant violations.
pub trait IntoInvariant {
    /// Converts this value into either an invariant verdict or a fatal
    /// [`crate::error::SimError`].
    ///
    /// # Errors
    ///
    /// Returns [`crate::error::SimError`] when the check closure itself failed due to an
    /// infrastructure, SQL, or decoding error.
    fn into_invariant(self) -> Result<sweep::InvariantStatus, crate::error::SimError>;
}

impl IntoInvariant for sweep::InvariantStatus {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, crate::error::SimError> {
        Ok(self)
    }
}

impl IntoInvariant for Result<(), crate::error::SimError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, crate::error::SimError> {
        self.map(|()| sweep::InvariantStatus::Held)
    }
}

impl IntoInvariant for Result<sweep::InvariantStatus, crate::error::SimError> {
    fn into_invariant(self) -> Result<sweep::InvariantStatus, crate::error::SimError> {
        self
    }
}

/// Evaluates `invariant` against `outcome`, short-circuiting on worker errors when
/// `worker_errors` is [`WorkerErrorHandling::Fail`].
///
/// # Errors
///
/// Propagates any [`crate::error::SimError`] returned by the invariant closure.
pub(crate) async fn evaluate_check<Inv, InvFut, Ret>(
    outcome: sim::SimOutcome,
    upstream: proxy_config::UpstreamEndpoint,
    worker_errors: WorkerErrorHandling,
    invariant: &Inv,
) -> Result<sweep::InvariantStatus, crate::error::SimError>
where
    Inv: Fn(CheckContext) -> InvFut + Send + Sync,
    InvFut: Future<Output = Ret> + Send,
    Ret: IntoInvariant,
{
    if worker_errors == WorkerErrorHandling::Fail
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
    fn into_invariant_converts_status_and_preserves_sim_errors() {
        assert_eq!(
            sweep::InvariantStatus::ok().into_invariant().unwrap(),
            sweep::InvariantStatus::Held
        );
        assert_eq!(
            sweep::InvariantStatus::violated("bad")
                .into_invariant()
                .unwrap(),
            sweep::InvariantStatus::Violated("bad".to_owned())
        );
        assert_eq!(
            Ok::<(), crate::error::SimError>(())
                .into_invariant()
                .unwrap(),
            sweep::InvariantStatus::Held
        );
        assert!(
            Err::<(), crate::error::SimError>(crate::error::SimError::NoWorkersRegistered)
                .into_invariant()
                .is_err(),
            "SimError must abort the run instead of becoming InvariantStatus::Violated"
        );
        assert_eq!(
            Ok::<_, crate::error::SimError>(sweep::InvariantStatus::violated("nope"))
                .into_invariant()
                .unwrap(),
            sweep::InvariantStatus::Violated("nope".to_owned())
        );
        assert!(
            Err::<sweep::InvariantStatus, crate::error::SimError>(
                crate::error::SimError::NoWorkersRegistered
            )
            .into_invariant()
            .is_err()
        );
    }

    #[tokio::test]
    async fn evaluate_check_respects_worker_error_handling() {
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
            WorkerErrorHandling::Fail,
            &|_ctx| async {
                panic!("closure must not run on WorkerErrorHandling::Fail");
                #[allow(unreachable_code)]
                sweep::InvariantStatus::Held
            },
        )
        .await
        .unwrap();
        assert_eq!(
            failed,
            sweep::InvariantStatus::Violated("w1 failed: boom".to_owned())
        );

        let ignored = evaluate_check(
            outcome.clone(),
            upstream(),
            WorkerErrorHandling::Ignore,
            &|ctx: CheckContext| async move {
                assert!(!ctx.outcome().all_workers_ok());
                Ok::<_, crate::error::SimError>(())
            },
        )
        .await
        .unwrap();
        assert_eq!(ignored, sweep::InvariantStatus::Held);

        let check_err = evaluate_check(
            outcome,
            upstream(),
            WorkerErrorHandling::Ignore,
            &|_ctx: CheckContext| async move {
                Err::<sweep::InvariantStatus, _>(crate::error::SimError::NoWorkersRegistered)
            },
        )
        .await;
        assert!(matches!(
            check_err,
            Err(crate::error::SimError::NoWorkersRegistered)
        ));
    }
}
