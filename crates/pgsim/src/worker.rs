//! Per-worker handle passed into simulated async tasks.

use std::{fmt, net::SocketAddr, ops::Range};

use pgsim_core::{choice, clock, effect, error as core_error, ids, trace};
use pgsim_proxy::{broker, config as proxy_config};

use crate::error;

/// Handle identifying a logical worker and directing its PostgreSQL connections through the proxy.
#[derive(Clone)]
pub struct WorkerHandle {
    id: ids::WorkerId,
    application_name: String,
    proxy_addr: SocketAddr,
    upstream: proxy_config::UpstreamEndpoint,
    url: String,
    broker: broker::BrokerHandle,
    clock: clock::ClockPolicy,
}

impl fmt::Debug for WorkerHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerHandle")
            .field("id", &self.id)
            .field("application_name", &self.application_name)
            .field("proxy_addr", &self.proxy_addr)
            .field("upstream", &self.upstream.redacted_url())
            .field("broker", &self.broker)
            .field("clock", &self.clock)
            .finish()
    }
}

impl WorkerHandle {
    pub(crate) fn new(
        id: ids::WorkerId,
        upstream: proxy_config::UpstreamEndpoint,
        proxy_addr: SocketAddr,
        broker: broker::BrokerHandle,
        clock: clock::ClockPolicy,
    ) -> Self {
        let application_name = id.application_name();
        let url = upstream
            .rewrite_endpoint_with_app_name(proxy_addr, &application_name)
            .to_string();

        Self {
            id,
            application_name,
            proxy_addr,
            upstream,
            url,
            broker,
            clock,
        }
    }

    /// Returns this worker's stable identifier.
    #[must_use]
    pub const fn id(&self) -> ids::WorkerId {
        self.id
    }

    /// Returns this worker's canonical PostgreSQL `application_name` (`pgsim:<id>`).
    #[must_use]
    pub fn application_name(&self) -> &str {
        &self.application_name
    }

    /// Returns a PostgreSQL statement binding the current transaction on a pooled connection to
    /// this worker via `SET LOCAL` semantics (`set_config(..., true)`).
    ///
    /// Formatted exclusively from this worker's typed `WorkerId` (`pgsim:<u32>`). Issue this as
    /// its own statement immediately after `BEGIN` in
    /// [`proxy_config::AttributionMode::DynamicSession`] mode so PostgreSQL emits
    /// `ParameterStatus("application_name", ...)` before application queries run and resets it
    /// automatically on `COMMIT` or `ROLLBACK`.
    #[must_use]
    pub fn bind_tx_sql(&self) -> String {
        format!(
            "SELECT set_config('application_name', '{}', true)",
            self.application_name
        )
    }

    /// Returns a PostgreSQL statement binding the current session on a pooled connection to this
    /// worker (`set_config(..., false)`).
    ///
    /// Formatted exclusively from this worker's typed `WorkerId` (`pgsim:<u32>`). Issue this as
    /// its own statement in [`proxy_config::AttributionMode::DynamicSession`] mode when attribution
    /// should persist across transactions on the same physical connection.
    #[must_use]
    pub fn bind_session_sql(&self) -> String {
        format!(
            "SELECT set_config('application_name', '{}', false)",
            self.application_name
        )
    }

    /// Returns the local listen address of the active simulation proxy.
    #[must_use]
    pub const fn proxy_addr(&self) -> SocketAddr {
        self.proxy_addr
    }

    /// Returns this worker's pre-rewritten proxy URL tagged with its `application_name`.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }

    /// Opens a `tokio-postgres` client connected through the simulation proxy with this
    /// worker's `application_name` and spawns a detached background I/O driver task using
    /// `tokio_postgres::NoTls`.
    ///
    /// Background driver errors occurring outside an active request are discarded because the
    /// spawned task handle is not retained. Callers requiring TLS or driver-error visibility
    /// should connect directly using [`Self::url`].
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Postgres`] if connecting through the proxy fails.
    #[cfg(feature = "tokio-postgres")]
    pub async fn connect(&self) -> Result<tokio_postgres::Client, error::SimError> {
        let (client, connection) =
            tokio_postgres::connect(&self.url, tokio_postgres::NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });

        if matches!(self.clock, clock::ClockPolicy::Virtual(_)) {
            client
                .batch_execute(proxy_config::VIRTUAL_CLOCK_SEARCH_PATH_SQL)
                .await?;
        }

        Ok(client)
    }

    /// Rewrites `base_url` to connect through the proxy with this worker's `application_name`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if `base_url` is not a valid PostgreSQL URL.
    pub fn connection_url(&self, base_url: &str) -> Result<String, error::SimError> {
        let endpoint = proxy_config::UpstreamEndpoint::parse(base_url)?;

        Ok(endpoint
            .rewrite_endpoint_with_app_name(self.proxy_addr, &self.application_name)
            .to_string())
    }

    /// Records a validated non-secret developer checkpoint event in the simulation trace.
    ///
    /// Callers must never place credentials, raw SQL text, or parameter values in `label`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Core`] if `label` is empty, exceeds
    /// [`trace::MAX_CHECKPOINT_LABEL_BYTES`], or contains ASCII control characters, or
    /// [`error::SimError::Proxy`] if the broker closed or rejected the checkpoint.
    pub async fn checkpoint(&self, label: impl AsRef<str>) -> Result<(), error::SimError> {
        let validated = trace::CheckpointLabel::new(label.as_ref())?;

        self.broker.checkpoint(self.id, validated).await?;

        Ok(())
    }

    /// Schedules a cross-service external side-effect step under `label`.
    ///
    /// Participates in deterministic scheduling, DPOR dependence tracking (steps sharing a label
    /// conflict; disjoint labels commute), virtual-clock advancement, `.trace` v1 persistence, and
    /// external fault injection. Callers must never place credentials, raw SQL text, request
    /// bodies, or parameter values in `label`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Core`] if `label` is empty, exceeds
    /// [`trace::MAX_EFFECT_LABEL_BYTES`], or contains ASCII control characters, or
    /// [`error::SimError::Proxy`] if the broker closed or rejected the step.
    pub async fn external_step(
        &self,
        label: impl AsRef<str>,
    ) -> Result<effect::ExternalStepOutcome, error::SimError> {
        let validated = trace::EffectLabel::new(label.as_ref())?;

        Ok(self.broker.external_step(self.id, validated).await?)
    }

    /// Marks this worker temporarily parked outside PostgreSQL.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed or rejected the transition.
    pub async fn parked(&self) -> Result<(), error::SimError> {
        self.broker.mark_parked(self.id).await?;

        Ok(())
    }

    /// Marks this worker runnable again after a parked phase.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed or rejected the transition.
    pub async fn unparked(&self) -> Result<(), error::SimError> {
        self.broker.mark_unparked(self.id).await?;

        Ok(())
    }

    /// Fetches a snapshot of worker states, queued step waiters, and completed steps.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed.
    pub async fn status(&self) -> Result<broker::BrokerStatus, error::SimError> {
        Ok(self.broker.status().await?)
    }

    /// Marks this worker done, releasing any database locks it held in the scheduler graph.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed or rejected the transition.
    pub async fn done(&self) -> Result<(), error::SimError> {
        self.broker.mark_done(self.id).await?;

        Ok(())
    }

    /// Reads the current virtual clock timestamp from the simulation broker.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed or virtual clock mode is disabled.
    pub async fn clock_now(&self) -> Result<clock::SimTimestamp, error::SimError> {
        Ok(self.broker.clock_now().await?)
    }

    /// Advances the virtual clock by `delta` and waits until PostgreSQL reflects the new time.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed, virtual clock mode is disabled,
    /// or advancing overflows [`clock::MAX_SIM_TIMESTAMP_MICROS`].
    pub async fn advance_clock(
        &self,
        delta: clock::ClockDelta,
    ) -> Result<clock::SimTimestamp, error::SimError> {
        Ok(self.broker.advance_clock(Some(self.id), delta).await?)
    }

    /// Returns the `SET search_path` statement routing `NOW()` and `clock_timestamp()` to
    /// `pgsim_clock`.
    ///
    /// Useful for external database drivers connecting via [`Self::url`] instead of
    /// `WorkerHandle::connect` (available with the `tokio-postgres` feature). Note that
    /// SQL-standard `CURRENT_TIMESTAMP` bypasses `search_path`.
    #[must_use]
    pub const fn virtual_clock_search_path_sql(&self) -> &'static str {
        proxy_config::VIRTUAL_CLOCK_SEARCH_PATH_SQL
    }

    /// Draws a deterministic choice value within `domain` from the broker's choice oracle.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Proxy`] if the broker closed, the oracle diverged, or the choice
    /// index overflowed.
    pub async fn any_index(
        &self,
        domain: choice::ChoiceDomain,
    ) -> Result<choice::ChoiceValue, error::SimError> {
        Ok(self.broker.choose(self.id, domain).await?)
    }

    /// Draws a deterministic `usize` uniformly from the half-open range `range`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Core`] if `range` is empty, or [`error::SimError::Proxy`] if the
    /// choice request fails.
    pub async fn any_range(&self, range: Range<usize>) -> Result<usize, error::SimError> {
        let domain = choice::ChoiceDomain::new(range.len())?;
        let val = self.broker.choose(self.id, domain).await?;

        Ok(range.start + val.get())
    }

    /// Draws a deterministic reference from the non-empty slice `options`.
    ///
    /// # Errors
    ///
    /// Returns [`error::SimError::Core`] if `options` is empty, or [`error::SimError::Proxy`] if
    /// the choice request fails.
    pub async fn any_choice<'a, T>(&self, options: &'a [T]) -> Result<&'a T, error::SimError> {
        let domain = choice::ChoiceDomain::new(options.len())?;
        let val = self.broker.choose(self.id, domain).await?;

        options.get(val.get()).ok_or_else(|| {
            error::SimError::Core(core_error::CoreError::ChoiceOutOfBounds {
                value: val.get(),
                domain_len: domain.len(),
            })
        })
    }
}
