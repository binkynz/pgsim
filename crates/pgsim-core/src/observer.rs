//! Event observers, trace recording, baseline fault-site collection, and observer composition.

use std::collections::BTreeMap;

use crate::{error, fault, ids, policy, trace};

mod coverage;

pub(crate) use coverage::tx_status_serde;
pub use coverage::{
    CommandBucket, CoverageCollector, CoverageFeature, CoverageNovelty, CoverageSnapshot,
    LockWaitEdge, RowCountBucket, TxStatusTransition,
};

/// Sink receiving structured simulation events emitted by a coordinator.
pub trait Observer {
    /// Observes a single simulation event.
    fn on_event(&mut self, event: &trace::TraceEvent);
}

impl<T: Observer + ?Sized> Observer for &mut T {
    fn on_event(&mut self, event: &trace::TraceEvent) {
        (**self).on_event(event);
    }
}

impl<T: Observer + ?Sized> Observer for Box<T> {
    fn on_event(&mut self, event: &trace::TraceEvent) {
        (**self).on_event(event);
    }
}

/// Zero-sized observer that discards all events.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Noop;

impl Observer for Noop {
    fn on_event(&mut self, _event: &trace::TraceEvent) {}
}

/// Observer that accumulates events in order to construct a validated [`trace::Trace`].
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct TraceRecorder {
    events: Vec<trace::TraceEvent>,
}

impl TraceRecorder {
    /// Creates an empty trace recorder.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Returns the recorded events in emission order.
    #[must_use]
    pub fn events(&self) -> &[trace::TraceEvent] {
        &self.events
    }

    /// Clears all accumulated events.
    pub fn clear(&mut self) {
        self.events.clear();
    }

    /// Builds a validated [`trace::Trace`] from the accumulated events without draining them.
    ///
    /// # Errors
    ///
    /// Propagates validation errors from [`trace::Trace::new`].
    pub fn build_trace(
        &self,
        seed: ids::Seed,
        mode: policy::ExplorationMode,
        workers: Vec<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
    ) -> Result<trace::Trace, error::CoreError> {
        trace::Trace::new(seed, mode, workers, faults, self.events.clone())
    }

    /// Consumes the recorder and builds a validated [`trace::Trace`].
    ///
    /// # Errors
    ///
    /// Propagates validation errors from [`trace::Trace::new`].
    pub fn into_trace(
        self,
        seed: ids::Seed,
        mode: policy::ExplorationMode,
        workers: Vec<ids::WorkerId>,
        faults: Vec<fault::ScheduledFault>,
    ) -> Result<trace::Trace, error::CoreError> {
        trace::Trace::new(seed, mode, workers, faults, self.events)
    }
}

impl Observer for TraceRecorder {
    fn on_event(&mut self, event: &trace::TraceEvent) {
        self.events.push(event.clone());
    }
}

/// Collects observed [`fault::FaultSite`] entries with monotonic per-worker indices.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct BaselineSiteCollector {
    sites: Vec<fault::FaultSite>,
    next_indices: BTreeMap<ids::WorkerId, ids::SiteIndex>,
}

impl BaselineSiteCollector {
    /// Creates an empty baseline site collector.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Records a newly observed site for `worker`, assigning its next monotonic [`ids::SiteIndex`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if the worker's site index overflows `u32::MAX`.
    pub fn record_site(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
    ) -> Result<fault::FaultSite, error::CoreError> {
        self.record_site_with_fingerprint(worker, kind, None)
    }

    /// Records a newly observed site for `worker` with an optional redacted SQL fingerprint,
    /// assigning its next monotonic [`ids::SiteIndex`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if the worker's site index overflows `u32::MAX`.
    pub fn record_site_with_fingerprint(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
    ) -> Result<fault::FaultSite, error::CoreError> {
        self.record_site_with_context(worker, kind, sql_fingerprint, None)
    }

    /// Records a newly observed site for `worker` with optional redacted SQL fingerprint and
    /// active isolation level, assigning its next monotonic [`ids::SiteIndex`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if the worker's site index overflows `u32::MAX`.
    pub fn record_site_with_context(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
    ) -> Result<fault::FaultSite, error::CoreError> {
        self.record_site_with_metadata(
            worker,
            kind,
            sql_fingerprint,
            isolation,
            fault::TxControlSite::Regular,
        )
    }

    /// Records a newly observed site for `worker` with optional redacted SQL fingerprint,
    /// active isolation level, and transaction-control classification, assigning its next
    /// monotonic [`ids::SiteIndex`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::SiteOverflow`] if the worker's site index overflows `u32::MAX`.
    pub fn record_site_with_metadata(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
        tx_control: fault::TxControlSite,
    ) -> Result<fault::FaultSite, error::CoreError> {
        let index = self
            .next_indices
            .get(&worker)
            .copied()
            .unwrap_or(ids::SiteIndex::ZERO);
        let next_index = index.next()?;

        self.next_indices.insert(worker, next_index);

        let site = fault::FaultSite::new(worker, index, kind)
            .with_fingerprint(sql_fingerprint)
            .with_isolation(isolation)
            .with_tx_control(tx_control);

        self.sites.push(site.clone());

        Ok(site)
    }

    /// Returns all collected baseline fault sites in observation order.
    #[must_use]
    pub fn sites(&self) -> &[fault::FaultSite] {
        &self.sites
    }

    /// Consumes the collector and returns all collected sites.
    #[must_use]
    pub fn into_sites(self) -> Vec<fault::FaultSite> {
        self.sites
    }
}

/// Composes two observers, forwarding every event to both in order.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct Tee<A, B> {
    first: A,
    second: B,
}

impl<A, B> Tee<A, B> {
    /// Creates a composite observer forwarding to `first` then `second`.
    #[must_use]
    pub const fn new(first: A, second: B) -> Self {
        Self { first, second }
    }

    /// Returns a shared reference to the first observer.
    #[must_use]
    pub const fn first(&self) -> &A {
        &self.first
    }

    /// Returns a shared reference to the second observer.
    #[must_use]
    pub const fn second(&self) -> &B {
        &self.second
    }

    /// Returns a mutable reference to the first observer.
    pub const fn first_mut(&mut self) -> &mut A {
        &mut self.first
    }

    /// Returns a mutable reference to the second observer.
    pub const fn second_mut(&mut self) -> &mut B {
        &mut self.second
    }

    /// Consumes the composite observer and returns both inner observers.
    #[must_use]
    pub fn into_parts(self) -> (A, B) {
        (self.first, self.second)
    }
}

impl<A, B> Observer for Tee<A, B>
where
    A: Observer,
    B: Observer,
{
    fn on_event(&mut self, event: &trace::TraceEvent) {
        self.first.on_event(event);
        self.second.on_event(event);
    }
}
