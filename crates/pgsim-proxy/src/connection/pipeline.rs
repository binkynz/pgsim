//! Single-source-of-truth sans-IO connection pipeline combining `pgwire_core::session::Session`,
//! unified prepared-statement/portal metadata, transactional isolation tracking, and FIFO
//! in-flight unit tracking.
//!
//! Uses a two-phase frontend API ([`ConnectionPipeline::plan_frontend`] followed by a
//! variant-specific commit method such as [`ConnectionPipeline::commit_injectable`],
//! [`ConnectionPipeline::commit_extended_sync`], [`ConnectionPipeline::commit_passthrough`], or
//! [`ConnectionPipeline::commit_terminate`]) so no state mutates before broker step grants or
//! fault-injection decisions complete, and illegal plan/ownership/probe pairings are uncompilable.

use std::{collections::VecDeque, time::Duration};

use pgsim_core::{fault, ids, observer, trace};
use pgwire_core::{
    backend, cancel, command_tag, frame, frontend, session, sqlstate, version, wire,
};

use super::{isolation, sql_scan};
use crate::{broker, error};

mod catalog;
mod unit;

pub(super) use unit::{ExtendedBatchGrant, RfqDisposition, StepOwnership, UnitKind, WaitProbe};

/// Pre-scanned payload for an injectable frontend unit (`Query`, `Execute`, or `FunctionCall`).
///
/// Carries the borrowed wire fields directly so [`ConnectionPipeline::commit_injectable`] cannot
/// pair a plan with a mismatched [`frontend::FrontendView`].
pub(super) enum InjectablePlan<'a> {
    /// Simple query (`'Q'`), always synced immediately.
    SimpleQuery {
        sql: wire::WireStr<'a>,
        scanned: sql_scan::ScannedSql,
    },
    /// Extended `Execute` (`'E'`), carrying whether the active unsynced batch holds a grant.
    ExtendedExecute {
        portal: wire::WireStr<'a>,
        max_rows: i32,
        batch_grant: ExtendedBatchGrant,
        meta: Option<catalog::PreparedMeta>,
    },
    /// Legacy fast-path `FunctionCall` (`'F'`), always synced immediately without closing portals.
    FunctionCall { raw_payload: &'a [u8] },
}

impl InjectablePlan<'_> {
    pub(super) const fn unit_kind(&self) -> UnitKind {
        match self {
            Self::SimpleQuery { .. } | Self::FunctionCall { .. } => UnitKind::Simple,
            Self::ExtendedExecute { .. } => UnitKind::Extended,
        }
    }

    pub(super) const fn batch_grant(&self) -> ExtendedBatchGrant {
        match self {
            Self::SimpleQuery { .. } | Self::FunctionCall { .. } => ExtendedBatchGrant::NotHeld,
            Self::ExtendedExecute { batch_grant, .. } => *batch_grant,
        }
    }

    pub(super) fn sql_fingerprint(&self) -> Option<trace::SqlFingerprint> {
        match self {
            Self::SimpleQuery { scanned, .. } => Some(scanned.fingerprint),
            Self::ExtendedExecute { meta, .. } => meta.as_ref().map(|m| m.fingerprint),
            Self::FunctionCall { .. } => None,
        }
    }

    pub(super) fn tx_control(&self) -> fault::TxControlSite {
        match self {
            Self::SimpleQuery { scanned, .. } => scanned.tx_control_site(),
            Self::ExtendedExecute { meta, .. } => meta
                .as_ref()
                .map_or(fault::TxControlSite::Regular, |m| m.tx_control),
            Self::FunctionCall { .. } => fault::TxControlSite::Regular,
        }
    }

    pub(super) const fn pass_through_ownership(&self) -> StepOwnership {
        match self.batch_grant() {
            ExtendedBatchGrant::NotHeld => StepOwnership::BrokerGranted,
            ExtendedBatchGrant::Held => StepOwnership::Ungranted,
        }
    }
}

/// Two-phase frontend plan token pairing classification with pre-scanned metadata.
///
/// Dropping a plan without calling its matching commit method leaves the pipeline completely
/// untouched.
pub(super) enum FrontendPlan<'a> {
    /// Simple query or extended `Execute` eligible for broker scheduling and fault injection.
    Injectable(InjectablePlan<'a>),
    /// Extended `Sync` (`'S'`) closing the current extended batch.
    ExtendedSync,
    /// Cache/control/data frame forwarded without acquiring a broker step.
    PassThrough,
    /// Client sent `Terminate` (`'X'`).
    Terminated,
}

/// Outcome of committing a preserved cache-management frame during extended fault recovery.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PreservedApplyOutcome {
    /// Frame was applied to the pipeline and may be written to the backend.
    Applied,
    /// Unsynced pipeline depth is at `max_pipeline_depth`; emit an internal `Sync` and retry.
    NeedsSync,
    /// Backend transitioned to streaming replication `COPY BOTH`.
    BypassCopyBoth,
    /// Session terminated.
    Terminated,
}

/// Internal result of advancing `pgwire_core::session::Session` for one frontend message.
enum SessionAdvance {
    Continue(backend::TransactionStatus),
    Stop(FrontendCommitOutcome),
}

/// Outcome of committing a validated frontend frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FrontendCommitOutcome {
    /// Frame accepted; continue proxying and write the frame to the backend.
    Continue,
    /// Backend entered streaming replication `COPY BOTH`; bypass scheduling.
    BypassCopyBoth,
    /// Client sent `Terminate` (`'X'`).
    Terminated,
}

/// Which backend frames must be written to the client after processing one backend message.
pub(super) enum FrameEmit {
    /// Suppress output (frame was buffered or swallowed).
    None,
    /// Write the current backend frame directly.
    Current,
    /// Flush buffered frames followed by the current backend frame.
    FlushThenCurrent(Vec<frame::RawFrame>),
    /// Flush buffered frames while suppressing the current backend frame.
    FlushOnly(Vec<frame::RawFrame>),
}

/// Redacted context describing a candidate commit or autocommit-DML fault site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct FaultSiteContext {
    pub(super) kind: fault::SiteKind,
    pub(super) sql_fingerprint: Option<trace::SqlFingerprint>,
    pub(super) isolation: Option<fault::IsolationLevel>,
}

/// Broker reporting disposition for a completed or buffered execution unit.
pub(super) enum UnitDisposition {
    /// Complete a broker-granted step together with its wire signals.
    BrokerGranted(broker::StepCompletion),
    /// Record wire coverage signals for an ungranted unit (omitted when empty).
    Ungranted(broker::UnitWireSignals),
}

/// Drain barrier signal emitted when a synthetic `Sync` or swallowed injected query finishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DrainSignal {
    None,
    InternalSyncDrained,
    InjectedSwallowed,
}

/// Candidate commit or autocommit-DML boundary awaiting broker fault evaluation.
///
/// When the unit's `ReadyForQuery` should be forwarded, it is already appended to
/// `pass_through_frames`, avoiding a clone when `RfqDisposition::Swallow` is active.
pub(super) struct CommitSiteEvent {
    site: FaultSiteContext,
    pass_through_frames: Vec<frame::RawFrame>,
    disposition: UnitDisposition,
}

impl CommitSiteEvent {
    pub(super) const fn site(&self) -> FaultSiteContext {
        self.site
    }

    pub(super) fn into_parts(self) -> (FaultSiteContext, Vec<frame::RawFrame>, UnitDisposition) {
        (self.site, self.pass_through_frames, self.disposition)
    }

    #[cfg(test)]
    pub(super) fn pass_through_frames(&self) -> &[frame::RawFrame] {
        &self.pass_through_frames
    }

    #[cfg(test)]
    pub(super) const fn disposition(&self) -> &UnitDisposition {
        &self.disposition
    }
}

/// Disposition returned by [`ConnectionPipeline::on_backend`] for one backend wire frame.
pub(super) enum BackendOutcome {
    /// Normal frame handling with optional client emission, broker disposition, and drain signal.
    Continue {
        emit: FrameEmit,
        disposition: Option<UnitDisposition>,
        drain: DrainSignal,
    },
    /// Commit or autocommit-DML boundary reached; caller evaluates broker fault policy before
    /// emitting buffered frames or completing the step.
    CommitSite(Box<CommitSiteEvent>),
    /// Backend entered streaming replication `COPY BOTH`; emit current frame and bypass scheduling.
    BypassCopyBoth,
    /// Session reached a terminal disconnect transition.
    Disconnect,
}

/// Deferred dynamic binding transition observed from PostgreSQL `ParameterStatus`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) enum PendingAppNameBinding {
    /// No `application_name` update is waiting to be applied.
    #[default]
    Unchanged,
    /// Rebind to this target once the pipeline is completely idle.
    Rebind(broker::ConnectionBinding),
}

/// Unified sans-IO state machine for one managed proxied connection.
pub(crate) struct ConnectionPipeline {
    session: session::Session,
    catalog: catalog::PreparedCatalog,
    isolation: isolation::TxIsolationState,
    units: VecDeque<unit::InFlightUnit>,
    pending_binding: PendingAppNameBinding,
}

impl ConnectionPipeline {
    /// Wraps an authenticated [`session::Session`].
    pub(crate) const fn new(session: session::Session) -> Self {
        Self {
            session,
            catalog: catalog::PreparedCatalog::new(),
            isolation: isolation::TxIsolationState::new(),
            units: VecDeque::new(),
            pending_binding: PendingAppNameBinding::Unchanged,
        }
    }

    /// Returns `true` when no execution unit or internal sync barrier is in flight.
    pub(super) fn is_idle(&self) -> bool {
        self.units.is_empty()
    }

    /// Takes any deferred `application_name` rebind once the pipeline is completely idle.
    ///
    /// Returns [`PendingAppNameBinding::Unchanged`] and retains the pending update while any unit
    /// remains in flight so rebinding cannot cross a step boundary.
    pub(super) fn take_pending_binding_if_idle(&mut self) -> PendingAppNameBinding {
        if !self.units.is_empty() {
            return PendingAppNameBinding::Unchanged;
        }

        std::mem::take(&mut self.pending_binding)
    }

    /// Returns the protocol version negotiated for this connection.
    pub(super) const fn protocol_version(&self) -> version::ProtocolVersion {
        self.session.info().version()
    }

    /// Returns the backend PID reported during authentication, if any.
    pub(super) const fn backend_pid(&self) -> Option<cancel::BackendPid> {
        match self.session.info().backend_key() {
            Some(key) => Some(key.pid),
            None => None,
        }
    }

    /// Reports whether the trailing unsynced extended batch already holds a broker step grant.
    pub(super) fn extended_batch_grant(&self) -> ExtendedBatchGrant {
        if matches!(
            self.units.back(),
            Some(unit::InFlightUnit::Client(client_unit))
                if client_unit.protocol.is_unsynced_extended()
                    && matches!(client_unit.step_ownership, StepOwnership::BrokerGranted)
        ) {
            return ExtendedBatchGrant::Held;
        }

        ExtendedBatchGrant::NotHeld
    }

    /// Returns the armed lock-wait poll delay for the active front client unit, if any.
    pub(super) fn armed_poll_delay(&self) -> Option<Duration> {
        match self.units.front() {
            Some(unit::InFlightUnit::Client(client_unit)) => client_unit.armed_poll_delay(),
            Some(unit::InFlightUnit::InternalSync { .. }) | None => None,
        }
    }

    /// Updates the lock-wait poll delay on the active front client unit, if armed.
    pub(super) fn set_poll_delay(&mut self, next_delay: Duration) {
        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
            client_unit.set_poll_delay(next_delay);
        }
    }

    /// Disarms the lock-wait probe on the active front client unit.
    pub(super) fn disarm_probe(&mut self) {
        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
            client_unit.wait_probe = WaitProbe::Disarmed;
        }
    }

    /// Clears all queued units on terminal fault abort or disconnect.
    pub(super) fn clear_units(&mut self) {
        self.units.clear();
    }

    /// Drains remaining queued units on exit and returns observed commands/SQLSTATEs without
    /// fabricating a `tx_from != tx_to` transition.
    pub(super) fn drain_wire_signals(&mut self) -> Vec<broker::UnitWireSignals> {
        let mut drained = Vec::new();

        while let Some(queued) = self.units.pop_front() {
            let mut signals = match queued {
                unit::InFlightUnit::Client(client_unit) => client_unit.wire_signals,
                unit::InFlightUnit::InternalSync { wire_signals, .. } => wire_signals,
            };

            signals.clear_transition();

            if !signals.is_empty() {
                drained.push(signals);
            }
        }

        drained
    }

    /// Computes the freshest effective isolation level for `plan` after any earlier pipelined
    /// units finish while awaiting a broker step grant.
    pub(super) fn isolation_for_plan(
        &self,
        plan: &InjectablePlan<'_>,
    ) -> Option<fault::IsolationLevel> {
        match plan {
            InjectablePlan::SimpleQuery { scanned, .. } => {
                let mut preview = self.catalog.preview_pending_state(self.isolation.clone());
                if scanned.statements.len() > 1 {
                    for stmt in &scanned.statements[..scanned.statements.len() - 1] {
                        preview.apply_effects(stmt, true);
                    }
                }
                preview.effective()
            }
            InjectablePlan::ExtendedExecute { .. } | InjectablePlan::FunctionCall { .. } => self
                .catalog
                .preview_pending_state(self.isolation.clone())
                .effective(),
        }
    }

    /// Read-only Phase 1 frontend planner performing zero state mutation.
    pub(super) fn plan_frontend<'a>(&self, view: &frontend::FrontendView<'a>) -> FrontendPlan<'a> {
        match view {
            frontend::FrontendView::Terminate => FrontendPlan::Terminated,
            frontend::FrontendView::Query { sql } => {
                let scanned = sql_scan::scan_sql(sql.as_str());

                FrontendPlan::Injectable(InjectablePlan::SimpleQuery { sql: *sql, scanned })
            }
            frontend::FrontendView::Execute { portal, max_rows } => {
                let meta = self.catalog.resolve_portal(portal.as_str());

                FrontendPlan::Injectable(InjectablePlan::ExtendedExecute {
                    portal: *portal,
                    max_rows: *max_rows,
                    batch_grant: self.extended_batch_grant(),
                    meta,
                })
            }
            frontend::FrontendView::FunctionCall { raw_payload } => {
                FrontendPlan::Injectable(InjectablePlan::FunctionCall { raw_payload })
            }
            frontend::FrontendView::Sync => FrontendPlan::ExtendedSync,
            _ => FrontendPlan::PassThrough,
        }
    }

    /// Commits a client `Terminate` (`'X'`) frame.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] if the session rejects the message.
    pub(super) fn commit_terminate(&mut self) -> Result<FrontendCommitOutcome, error::ProxyError> {
        self.commit_session_only(&frontend::FrontendView::Terminate)
    }

    /// Commits an extended-protocol `Sync` (`'S'`) closing the current extended batch.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] if the session rejects the message.
    pub(super) fn commit_extended_sync(
        &mut self,
    ) -> Result<FrontendCommitOutcome, error::ProxyError> {
        let tx_status = match self.advance_frontend_session(&frontend::FrontendView::Sync)? {
            SessionAdvance::Continue(status) => status,
            SessionAdvance::Stop(outcome) => return Ok(outcome),
        };

        self.catalog
            .push_pending(catalog::PendingOp::SyncBoundary)?;
        self.finish_extended_sync_unit(tx_status);
        self.assert_invariants();

        Ok(FrontendCommitOutcome::Continue)
    }

    /// Commits a cache, control, or data pass-through frame that never acquires a broker step or
    /// arms a wait probe.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] if the session rejects the message.
    pub(super) fn commit_passthrough(
        &mut self,
        view: &frontend::FrontendView<'_>,
    ) -> Result<FrontendCommitOutcome, error::ProxyError> {
        if let SessionAdvance::Stop(outcome) = self.advance_frontend_session(view)? {
            return Ok(outcome);
        }

        self.apply_catalog_only(view)?;
        self.assert_invariants();

        Ok(FrontendCommitOutcome::Continue)
    }

    /// Commits an injectable `Query`, `Execute`, or `FunctionCall` plan with its broker step
    /// ownership and lock-wait probe configuration.
    ///
    /// Because `plan` carries the borrowed wire fields of its originating
    /// [`frontend::FrontendView`], mismatched plan/view pairings are unrepresentable.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Wire`] if the session rejects the message.
    pub(super) fn commit_injectable(
        &mut self,
        plan: InjectablePlan<'_>,
        ownership: StepOwnership,
        wait_probe: WaitProbe,
    ) -> Result<FrontendCommitOutcome, error::ProxyError> {
        let view = match &plan {
            InjectablePlan::SimpleQuery { sql, .. } => frontend::FrontendView::Query { sql: *sql },
            InjectablePlan::ExtendedExecute {
                portal, max_rows, ..
            } => frontend::FrontendView::Execute {
                portal: *portal,
                max_rows: *max_rows,
            },
            InjectablePlan::FunctionCall { raw_payload } => {
                frontend::FrontendView::FunctionCall { raw_payload }
            }
        };

        let tx_status = match self.advance_frontend_session(&view)? {
            SessionAdvance::Continue(status) => status,
            SessionAdvance::Stop(outcome) => return Ok(outcome),
        };

        match plan {
            InjectablePlan::SimpleQuery { scanned, .. } => {
                let fp = scanned.fingerprint;
                self.catalog.push_pending(catalog::PendingOp::SimpleQuery {
                    statements: VecDeque::from(scanned.statements),
                })?;
                let client_unit = unit::ClientUnit::new(
                    unit::UnitProtocol::simple(Some(fp)),
                    tx_status,
                    ownership,
                    RfqDisposition::Forward,
                    wait_probe,
                );
                self.units
                    .push_back(unit::InFlightUnit::Client(client_unit));
            }
            InjectablePlan::ExtendedExecute { meta, .. } => {
                let (fp, effects) = match meta {
                    Some(m) => (Some(m.fingerprint), m.effects),
                    None => (None, Vec::new()),
                };
                self.catalog
                    .push_pending(catalog::PendingOp::Execute { effects })?;
                self.record_extended_execute_unit(tx_status, ownership, wait_probe, fp);
            }
            InjectablePlan::FunctionCall { .. } => {
                self.catalog
                    .push_pending(catalog::PendingOp::FunctionCall)?;
                let client_unit = unit::ClientUnit::new(
                    unit::UnitProtocol::simple(None),
                    tx_status,
                    ownership,
                    RfqDisposition::Forward,
                    wait_probe,
                );
                self.units
                    .push_back(unit::InFlightUnit::Client(client_unit));
            }
        }

        self.assert_invariants();

        Ok(FrontendCommitOutcome::Continue)
    }

    fn commit_session_only(
        &mut self,
        view: &frontend::FrontendView<'_>,
    ) -> Result<FrontendCommitOutcome, error::ProxyError> {
        match self.session.on_frontend(view)? {
            session::SessionTransition::Continue(_) => Ok(FrontendCommitOutcome::Continue),
            session::SessionTransition::BypassCopyBoth => Ok(FrontendCommitOutcome::BypassCopyBoth),
            session::SessionTransition::Terminated => Ok(FrontendCommitOutcome::Terminated),
            _ => Err(error::ProxyError::SessionClosed {
                detail: "unexpected frontend session transition",
            }),
        }
    }

    fn advance_frontend_session(
        &mut self,
        view: &frontend::FrontendView<'_>,
    ) -> Result<SessionAdvance, error::ProxyError> {
        match self.session.on_frontend(view)? {
            session::SessionTransition::Continue(_) => {
                Ok(SessionAdvance::Continue(self.session.tx_status()))
            }
            session::SessionTransition::BypassCopyBoth => {
                Ok(SessionAdvance::Stop(FrontendCommitOutcome::BypassCopyBoth))
            }
            session::SessionTransition::Terminated => {
                Ok(SessionAdvance::Stop(FrontendCommitOutcome::Terminated))
            }
            _ => Err(error::ProxyError::SessionClosed {
                detail: "unexpected frontend session transition",
            }),
        }
    }

    /// Atomically applies a preserved cache-management frame (`Parse`/`Close`/`Describe(S)`)
    /// while checking `max_pipeline_depth` before mutating any state.
    pub(super) fn commit_preserved_frontend(
        &mut self,
        view: &frontend::FrontendView<'_>,
    ) -> Result<PreservedApplyOutcome, error::ProxyError> {
        let limit = self.session.info().limits().max_pipeline_depth.get();
        if self.session.unsynced_depth() >= limit {
            return Ok(PreservedApplyOutcome::NeedsSync);
        }

        match self.session.on_frontend(view)? {
            session::SessionTransition::Continue(_) => {
                self.apply_catalog_only(view)?;
                self.assert_invariants();
                Ok(PreservedApplyOutcome::Applied)
            }
            session::SessionTransition::BypassCopyBoth => Ok(PreservedApplyOutcome::BypassCopyBoth),
            session::SessionTransition::Terminated => Ok(PreservedApplyOutcome::Terminated),
            _ => Err(error::ProxyError::SessionClosed {
                detail: "unexpected preserved frontend session transition",
            }),
        }
    }

    /// Atomically advances the session with an injected simple query and enqueues its tracking unit.
    pub(super) fn commit_injected_query(
        &mut self,
        sql: wire::WireStr<'static>,
        ownership: StepOwnership,
        rfq_disposition: RfqDisposition,
        wait_probe: WaitProbe,
    ) -> Result<(), error::ProxyError> {
        let query_view = frontend::FrontendView::Query { sql };
        match self.session.on_frontend(&query_view)? {
            session::SessionTransition::Continue(_) => {
                let tx_status = self.session.tx_status();
                let scanned = sql_scan::scan_sql(sql.as_str());
                self.catalog.push_pending(catalog::PendingOp::SimpleQuery {
                    statements: VecDeque::from(scanned.statements),
                })?;
                let client_unit = unit::ClientUnit::new(
                    unit::UnitProtocol::simple(None),
                    tx_status,
                    ownership,
                    rfq_disposition,
                    wait_probe,
                );
                self.units
                    .push_back(unit::InFlightUnit::Client(client_unit));
                self.assert_invariants();

                Ok(())
            }
            session::SessionTransition::BypassCopyBoth | session::SessionTransition::Terminated => {
                Err(error::ProxyError::SessionClosed {
                    detail: "injected simple query terminated session unexpectedly",
                })
            }
            _ => Err(error::ProxyError::SessionClosed {
                detail: "unexpected injected simple query transition",
            }),
        }
    }

    /// Atomically advances the session with an internal `Sync` and enqueues a swallow barrier,
    /// absorbing any trailing unsynced extended client unit in FIFO wire order.
    pub(super) fn commit_internal_sync(&mut self) -> Result<(), error::ProxyError> {
        match self.session.on_frontend(&frontend::FrontendView::Sync)? {
            session::SessionTransition::Continue(_) => {
                let tx_status = self.session.tx_status();
                self.catalog
                    .push_pending(catalog::PendingOp::SyncBoundary)?;

                let (buffered_frames, wire_signals) = if matches!(
                    self.units.back(),
                    Some(unit::InFlightUnit::Client(client_unit))
                        if client_unit.protocol.is_unsynced_extended()
                ) && let Some(unit::InFlightUnit::Client(
                    client_unit,
                )) = self.units.pop_back()
                {
                    client_unit.into_buffered_frames_and_signals()
                } else {
                    (Vec::new(), broker::UnitWireSignals::new(tx_status))
                };

                self.units.push_back(unit::InFlightUnit::InternalSync {
                    buffered_frames,
                    wire_signals,
                });
                self.assert_invariants();

                Ok(())
            }
            session::SessionTransition::BypassCopyBoth | session::SessionTransition::Terminated => {
                Err(error::ProxyError::SessionClosed {
                    detail: "internal sync terminated session unexpectedly",
                })
            }
            _ => Err(error::ProxyError::SessionClosed {
                detail: "unexpected internal sync transition",
            }),
        }
    }

    /// Advances the unified pipeline for one backend wire frame using `Session`'s emitted
    /// [`session::BackendEvent`] as the single source of truth.
    pub(super) fn on_backend(
        &mut self,
        frame: &frame::RawFrame,
    ) -> Result<BackendOutcome, error::ProxyError> {
        let pre_rfq_isolation = self.isolation.effective();
        let view = backend::BackendView::decode(frame, self.protocol_version())?;
        if let backend::BackendView::ParameterStatus { name, value } = &view
            && name.as_str() == "application_name"
        {
            let target = match ids::WorkerId::parse_application_name(value.as_str()) {
                Some(worker) => broker::ConnectionBinding::Bound(worker),
                None => broker::ConnectionBinding::Unbound,
            };
            self.pending_binding = PendingAppNameBinding::Rebind(target);
        }
        let transition = self.session.on_backend(&view)?;

        let event = match transition {
            session::SessionTransition::Continue(event) => event,
            session::SessionTransition::BypassCopyBoth => {
                return Ok(BackendOutcome::BypassCopyBoth);
            }
            session::SessionTransition::Terminated => return Ok(BackendOutcome::Disconnect),
            _ => {
                return Err(error::ProxyError::SessionClosed {
                    detail: "unexpected backend session transition",
                });
            }
        };

        let outcome = self.apply_backend_event(event, frame, pre_rfq_isolation);
        self.assert_invariants();

        Ok(outcome)
    }

    fn apply_catalog_only(
        &mut self,
        view: &frontend::FrontendView<'_>,
    ) -> Result<(), error::ProxyError> {
        match view {
            frontend::FrontendView::Parse { statement, sql, .. } => {
                let scanned = sql_scan::scan_sql(sql.as_str());
                let meta = catalog::PreparedMeta {
                    fingerprint: scanned.fingerprint,
                    tx_control: scanned.tx_control_site(),
                    effects: scanned.into_flat_effects(),
                };
                self.catalog.push_pending(catalog::PendingOp::Parse {
                    statement: statement.as_str().to_owned(),
                    meta,
                })?;
            }
            frontend::FrontendView::Bind {
                portal, statement, ..
            } => {
                self.catalog.push_pending(catalog::PendingOp::Bind {
                    portal: portal.as_str().to_owned(),
                    statement: statement.as_str().to_owned(),
                })?;
            }
            frontend::FrontendView::Close { kind, name } => {
                self.catalog.push_pending(catalog::PendingOp::Close {
                    kind: *kind,
                    name: name.as_str().to_owned(),
                })?;
            }
            frontend::FrontendView::Sync => {
                self.catalog
                    .push_pending(catalog::PendingOp::SyncBoundary)?;
            }
            _ => {}
        }

        Ok(())
    }

    fn record_extended_execute_unit(
        &mut self,
        tx_status: backend::TransactionStatus,
        ownership: StepOwnership,
        wait_probe: WaitProbe,
        sql_fingerprint: Option<trace::SqlFingerprint>,
    ) {
        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.back_mut()
            && client_unit.protocol.is_unsynced_extended()
        {
            if matches!(ownership, StepOwnership::BrokerGranted) {
                client_unit.step_ownership = StepOwnership::BrokerGranted;
            }
            client_unit.wait_probe = wait_probe;
            client_unit
                .protocol
                .push_extended_fingerprint(sql_fingerprint);
            return;
        }

        let client_unit = unit::ClientUnit::new(
            unit::UnitProtocol::extended(unit::UnitSyncState::Unsynced, sql_fingerprint),
            tx_status,
            ownership,
            RfqDisposition::Forward,
            wait_probe,
        );
        self.units
            .push_back(unit::InFlightUnit::Client(client_unit));
    }

    fn finish_extended_sync_unit(&mut self, tx_status: backend::TransactionStatus) {
        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.back_mut()
            && client_unit.protocol.is_unsynced_extended()
        {
            client_unit.protocol.mark_synced();
            return;
        }

        self.units
            .push_back(unit::InFlightUnit::Client(unit::ClientUnit::new(
                unit::UnitProtocol::extended_empty_synced(),
                tx_status,
                StepOwnership::Ungranted,
                RfqDisposition::Forward,
                WaitProbe::Disarmed,
            )));
    }

    fn apply_backend_event(
        &mut self,
        event: session::BackendEvent,
        frame: &frame::RawFrame,
        pre_rfq_isolation: Option<fault::IsolationLevel>,
    ) -> BackendOutcome {
        match event {
            session::BackendEvent::Async => Self::emit_continue(FrameEmit::Current),
            session::BackendEvent::ParseComplete => {
                self.catalog.on_parse_complete();
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::BindComplete => {
                self.catalog.on_bind_complete();
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::CloseComplete => {
                self.catalog.on_close_complete();
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::EmptyQueryResponse | session::BackendEvent::PortalSuspended => {
                self.catalog.discard_next_execution();
                if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
                    let _ = client_unit.protocol.pop_fingerprint();
                }
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::CopyInStarted => {
                if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
                    client_unit.record_copy_in();
                }
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::CopyOutStarted => {
                if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
                    client_unit.record_copy_out();
                }
                self.buffer_or_forward(frame)
            }
            session::BackendEvent::CommandComplete { kind, .. } => {
                self.handle_command_complete(kind, frame)
            }
            session::BackendEvent::Error { sqlstate } => self.handle_error(sqlstate),
            session::BackendEvent::ReadyForQuery { status, .. } => {
                self.handle_ready_for_query(status, frame, pre_rfq_isolation)
            }
            _ => self.buffer_or_forward(frame),
        }
    }

    fn handle_command_complete(
        &mut self,
        kind: command_tag::CommandKind,
        frame: &frame::RawFrame,
    ) -> BackendOutcome {
        let pre_cmd_isolation = self.isolation.effective();
        let (effects, multi_stmt_simple) = self.catalog.pop_next_command_effects();
        self.isolation
            .apply_command_complete(kind, &effects, multi_stmt_simple);

        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
            let emit =
                client_unit.record_command_complete(kind, &effects, frame, pre_cmd_isolation);
            return Self::emit_continue(emit);
        }

        let bucket = observer::CommandBucket::from_command_kind(kind);
        if let Some(front) = self.units.front_mut() {
            front.wire_signals_mut().record_command(bucket);
            return Self::emit_continue(FrameEmit::Current);
        }

        let mut signals = broker::UnitWireSignals::new(self.session.tx_status());
        signals.record_command(bucket);

        BackendOutcome::Continue {
            emit: FrameEmit::Current,
            disposition: Some(UnitDisposition::Ungranted(signals)),
            drain: DrainSignal::None,
        }
    }

    fn handle_error(&mut self, sqlstate: Option<sqlstate::SqlState>) -> BackendOutcome {
        if self.catalog.on_error() {
            self.isolation.on_simple_query_error();
        }

        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
            let emit = match client_unit.record_error(sqlstate) {
                Some(flushed) => FrameEmit::FlushThenCurrent(flushed),
                None => FrameEmit::Current,
            };
            return Self::emit_continue(emit);
        }

        if let Some(code) = sqlstate {
            if let Some(front) = self.units.front_mut() {
                front.wire_signals_mut().record_sqlstate(code);
                return Self::emit_continue(FrameEmit::Current);
            }

            let mut signals = broker::UnitWireSignals::new(self.session.tx_status());
            signals.record_sqlstate(code);

            return BackendOutcome::Continue {
                emit: FrameEmit::Current,
                disposition: Some(UnitDisposition::Ungranted(signals)),
                drain: DrainSignal::None,
            };
        }

        Self::emit_continue(FrameEmit::Current)
    }

    fn handle_ready_for_query(
        &mut self,
        status: backend::TransactionStatus,
        frame: &frame::RawFrame,
        pre_rfq_isolation: Option<fault::IsolationLevel>,
    ) -> BackendOutcome {
        self.catalog.on_ready_for_query(status);
        self.isolation.on_ready_for_query(status);

        let Some(popped) = self.pop_ready_for_query(status) else {
            return Self::emit_continue(FrameEmit::Current);
        };

        match popped {
            unit::InFlightUnit::InternalSync {
                buffered_frames,
                mut wire_signals,
            } => {
                wire_signals.finish_at(status);
                let disposition =
                    (!wire_signals.is_empty()).then_some(UnitDisposition::Ungranted(wire_signals));
                let emit = if buffered_frames.is_empty() {
                    FrameEmit::None
                } else {
                    FrameEmit::FlushOnly(buffered_frames)
                };

                BackendOutcome::Continue {
                    emit,
                    disposition,
                    drain: DrainSignal::InternalSyncDrained,
                }
            }
            unit::InFlightUnit::Client(mut client_unit) => {
                let (site_kind, sql_fingerprint, site_isolation, mut pass_through_frames) =
                    client_unit.take_site_and_frames(status);
                let tx_transition = client_unit.tx_transition(status);
                let mut wire_signals = std::mem::take(&mut client_unit.wire_signals);
                wire_signals.finish_at(status);

                let disposition = match client_unit.step_ownership {
                    StepOwnership::BrokerGranted => {
                        UnitDisposition::BrokerGranted(broker::StepCompletion {
                            pid: self.backend_pid(),
                            tx_status: status,
                            tx_transition,
                            wire_signals,
                            sql_fingerprint: sql_fingerprint.or(client_unit.last_sql_fingerprint),
                        })
                    }
                    StepOwnership::Ungranted => UnitDisposition::Ungranted(wire_signals),
                };

                if let Some(kind) = site_kind {
                    if matches!(client_unit.rfq_disposition, RfqDisposition::Forward) {
                        pass_through_frames.push(frame.clone());
                    }

                    return BackendOutcome::CommitSite(Box::new(CommitSiteEvent {
                        site: FaultSiteContext {
                            kind,
                            sql_fingerprint,
                            isolation: site_isolation.or(pre_rfq_isolation),
                        },
                        pass_through_frames,
                        disposition,
                    }));
                }

                let disposition = match disposition {
                    granted @ UnitDisposition::BrokerGranted(_) => Some(granted),
                    UnitDisposition::Ungranted(signals) => {
                        (!signals.is_empty()).then_some(UnitDisposition::Ungranted(signals))
                    }
                };

                let emit = match (pass_through_frames.is_empty(), client_unit.rfq_disposition) {
                    (true, RfqDisposition::Forward) => FrameEmit::Current,
                    (true, RfqDisposition::Swallow) => FrameEmit::None,
                    (false, RfqDisposition::Forward) => {
                        FrameEmit::FlushThenCurrent(pass_through_frames)
                    }
                    (false, RfqDisposition::Swallow) => FrameEmit::FlushOnly(pass_through_frames),
                };

                let drain = match client_unit.rfq_disposition {
                    RfqDisposition::Swallow => DrainSignal::InjectedSwallowed,
                    RfqDisposition::Forward => DrainSignal::None,
                };

                BackendOutcome::Continue {
                    emit,
                    disposition,
                    drain,
                }
            }
        }
    }

    fn pop_ready_for_query(
        &mut self,
        status: backend::TransactionStatus,
    ) -> Option<unit::InFlightUnit> {
        let popped = self.units.pop_front()?;

        if let Some(next) = self.units.front_mut() {
            match next {
                unit::InFlightUnit::Client(client_unit) => {
                    client_unit.tx.effective_status = status;
                    client_unit.wire_signals.reset_tx_status(status);
                }
                unit::InFlightUnit::InternalSync { wire_signals, .. } => {
                    wire_signals.reset_tx_status(status);
                }
            }
        }

        Some(popped)
    }

    fn buffer_or_forward(&mut self, frame: &frame::RawFrame) -> BackendOutcome {
        if let Some(unit::InFlightUnit::Client(client_unit)) = self.units.front_mut() {
            return Self::emit_continue(client_unit.buffer_if_pending(frame));
        }

        Self::emit_continue(FrameEmit::Current)
    }

    const fn emit_continue(emit: FrameEmit) -> BackendOutcome {
        BackendOutcome::Continue {
            emit,
            disposition: None,
            drain: DrainSignal::None,
        }
    }

    /// Verifies lockstep invariants between `Session` and the unified unit/catalog queue.
    #[cfg(debug_assertions)]
    pub(super) fn assert_invariants(&self) {
        let synced_units = self.units.iter().filter(|u| u.is_synced()).count();
        debug_assert_eq!(
            synced_units,
            self.session.pending_ready_for_queries(),
            "pipeline synced unit count drifted from Session::pending_ready_for_queries"
        );

        let unsynced_count = self.units.iter().filter(|u| !u.is_synced()).count();
        debug_assert!(
            unsynced_count <= 1,
            "at most one trailing unsynced extended unit may exist"
        );

        if let Some(back) = self.units.back()
            && !back.is_synced()
        {
            debug_assert!(
                self.session.unsynced_depth() > 0,
                "unsynced extended unit requires positive Session::unsynced_depth"
            );
        }
    }

    #[cfg(not(debug_assertions))]
    pub(super) const fn assert_invariants(&self) {}
}

#[cfg(test)]
mod tests;
