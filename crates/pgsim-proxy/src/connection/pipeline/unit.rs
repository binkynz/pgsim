//! Per-unit in-flight protocol, commit-buffering, and lock-wait tracking types for
//! [`super::ConnectionPipeline`].

use std::{collections::VecDeque, time::Duration};

use pgsim_core::{fault, observer, trace};
use pgwire_core::{backend, cancel, command_tag, frame, sqlstate};

use super::super::sql_scan;
use crate::{broker, connection::pipeline};

/// Tracks whether an active unit holds a broker-granted step turn to complete on `ReadyForQuery`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) enum StepOwnership {
    /// No broker step grant is held by this unit.
    Ungranted,
    /// Broker granted a step turn for this unit; complete it when the unit finishes.
    BrokerGranted,
}

/// Whether the trailing unsynced extended-query batch already holds a broker step grant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) enum ExtendedBatchGrant {
    /// No trailing unsynced extended unit holds a broker step grant.
    NotHeld,
    /// An earlier `Execute` in the current unsynced batch already acquired a broker step grant.
    Held,
}

/// Whether a unit's backend `ReadyForQuery` should be forwarded to the client or swallowed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) enum RfqDisposition {
    /// Forward `ReadyForQuery` to the client.
    Forward,
    /// Swallow `ReadyForQuery` (for example, an injected query behind a client `Flush`).
    Swallow,
}

/// Protocol shape of a client execution unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) enum UnitKind {
    /// Simple query (`'Q'`), always synced immediately.
    Simple,
    /// Extended-query execution batch (`'E'` ... `'S'`).
    Extended,
}

/// Whether a queued client unit has received its closing `Sync` boundary.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UnitSyncState {
    Unsynced,
    Synced,
}

/// Lock-wait polling timer state for a tracked execution unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::connection) enum WaitProbe {
    /// No lock-wait probe timer is active.
    Disarmed,
    /// Poll `pg_blocking_pids()` after `next_delay`.
    Armed { next_delay: Duration },
}

/// Direction of the most recent `COPY` response observed for the current command in a unit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum CopyDirection {
    /// No `COPY` response observed yet for the current command.
    None,
    /// `CopyInResponse` (`'G'`): `COPY ... FROM STDIN` (write).
    CopyIn,
    /// `CopyOutResponse` (`'H'`): `COPY ... TO STDOUT` (read-only).
    CopyOut,
}

/// Distinguishes explicit `COMMIT` buffering from single-statement autocommit-DML buffering.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BufferedKind {
    Commit,
    AutocommitDml,
}

/// Algebraic state of commit/DML buffering with its attributed SQL fingerprint and effective
/// isolation level captured prior to transaction teardown.
enum CommitBoundary {
    Observing,
    InExplicitTx,
    Buffered {
        kind: BufferedKind,
        frames: Vec<frame::RawFrame>,
        fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum TxActivity {
    Normal,
    /// At least one non-tx-ending command completed inside this unit; a later `COMMIT`/`ROLLBACK`
    /// in the same unit makes post-`ReadyForQuery` `pg_locks` blind to locks released on exit.
    CommandSeen,
    Ended,
    Ambiguous,
}

/// Protocol-specific shape, sync state, and SQL fingerprint queue for a [`ClientUnit`].
pub(super) enum UnitProtocol {
    Simple {
        fingerprint: Option<trace::SqlFingerprint>,
    },
    Extended {
        sync_state: UnitSyncState,
        fingerprints: VecDeque<Option<trace::SqlFingerprint>>,
    },
}

impl UnitProtocol {
    pub(super) const fn simple(fingerprint: Option<trace::SqlFingerprint>) -> Self {
        Self::Simple { fingerprint }
    }

    pub(super) fn extended(
        sync_state: UnitSyncState,
        first_fingerprint: Option<trace::SqlFingerprint>,
    ) -> Self {
        let mut fingerprints = VecDeque::new();
        fingerprints.push_back(first_fingerprint);

        Self::Extended {
            sync_state,
            fingerprints,
        }
    }

    pub(super) const fn extended_empty_synced() -> Self {
        Self::Extended {
            sync_state: UnitSyncState::Synced,
            fingerprints: VecDeque::new(),
        }
    }

    #[cfg(debug_assertions)]
    pub(super) const fn is_synced(&self) -> bool {
        match self {
            Self::Simple { .. } => true,
            Self::Extended { sync_state, .. } => matches!(sync_state, UnitSyncState::Synced),
        }
    }

    pub(super) const fn is_unsynced_extended(&self) -> bool {
        matches!(
            self,
            Self::Extended {
                sync_state: UnitSyncState::Unsynced,
                ..
            }
        )
    }

    pub(super) fn peek_fingerprint(&self) -> Option<trace::SqlFingerprint> {
        match self {
            Self::Simple { fingerprint } => *fingerprint,
            Self::Extended { fingerprints, .. } => fingerprints.front().copied().flatten(),
        }
    }

    pub(super) fn peek_fingerprint_slot(&self) -> Option<Option<trace::SqlFingerprint>> {
        match self {
            Self::Simple { fingerprint } => Some(*fingerprint),
            Self::Extended { fingerprints, .. } => fingerprints.front().copied(),
        }
    }

    pub(super) fn pop_fingerprint(&mut self) -> Option<trace::SqlFingerprint> {
        match self {
            Self::Simple { fingerprint } => *fingerprint,
            Self::Extended { fingerprints, .. } => fingerprints.pop_front().flatten(),
        }
    }

    pub(super) fn push_extended_fingerprint(&mut self, fp: Option<trace::SqlFingerprint>) {
        if let Self::Extended { fingerprints, .. } = self {
            fingerprints.push_back(fp);
        }
    }

    pub(super) fn clear_extended_fingerprints(&mut self) {
        if let Self::Extended { fingerprints, .. } = self {
            fingerprints.clear();
        }
    }

    pub(super) const fn mark_synced(&mut self) {
        if let Self::Extended { sync_state, .. } = self {
            *sync_state = UnitSyncState::Synced;
        }
    }
}

/// Transaction status, commit-buffering boundary, and completion activity for one [`ClientUnit`].
pub(super) struct UnitTxTracker {
    pub(super) effective_status: backend::TransactionStatus,
    boundary: CommitBoundary,
    activity: TxActivity,
    copy_direction: CopyDirection,
}

impl UnitTxTracker {
    const fn new(effective_status: backend::TransactionStatus) -> Self {
        Self {
            effective_status,
            boundary: CommitBoundary::Observing,
            activity: TxActivity::Normal,
            copy_direction: CopyDirection::None,
        }
    }

    fn advance_boundary(
        &mut self,
        cmd_kind: command_tag::CommandKind,
        is_full_rollback: bool,
        cmd_fp: Option<trace::SqlFingerprint>,
        pre_cmd_isolation: Option<fault::IsolationLevel>,
        frame: &frame::RawFrame,
    ) -> pipeline::FrameEmit {
        let copy_direction = std::mem::replace(&mut self.copy_direction, CopyDirection::None);

        match &mut self.boundary {
            CommitBoundary::Buffered {
                kind: BufferedKind::Commit,
                frames,
                ..
            } => {
                frames.push(frame.clone());
                pipeline::FrameEmit::None
            }
            CommitBoundary::Buffered {
                kind: BufferedKind::AutocommitDml,
                frames,
                ..
            } => {
                if cmd_kind.is_commit() {
                    let mut moved = std::mem::take(frames);
                    moved.push(frame.clone());
                    self.boundary = CommitBoundary::Buffered {
                        kind: BufferedKind::Commit,
                        frames: moved,
                        fingerprint: cmd_fp,
                        isolation: pre_cmd_isolation,
                    };
                    return pipeline::FrameEmit::None;
                }
                if is_full_rollback {
                    let flushed = std::mem::take(frames);
                    self.boundary = CommitBoundary::Observing;
                    self.effective_status = backend::TransactionStatus::Idle;
                    return pipeline::FrameEmit::FlushThenCurrent(flushed);
                }

                frames.push(frame.clone());
                pipeline::FrameEmit::None
            }
            CommitBoundary::InExplicitTx => {
                if cmd_kind.is_commit() {
                    self.boundary = CommitBoundary::Buffered {
                        kind: BufferedKind::Commit,
                        frames: vec![frame.clone()],
                        fingerprint: cmd_fp,
                        isolation: pre_cmd_isolation,
                    };
                    return pipeline::FrameEmit::None;
                }
                if is_full_rollback {
                    self.boundary = CommitBoundary::Observing;
                    self.effective_status = backend::TransactionStatus::Idle;
                }

                pipeline::FrameEmit::Current
            }
            CommitBoundary::Observing => {
                if cmd_kind.is_commit() {
                    self.boundary = CommitBoundary::Buffered {
                        kind: BufferedKind::Commit,
                        frames: vec![frame.clone()],
                        fingerprint: cmd_fp,
                        isolation: pre_cmd_isolation,
                    };
                    return pipeline::FrameEmit::None;
                }
                if cmd_kind.is_begin() {
                    self.boundary = CommitBoundary::InExplicitTx;
                    return pipeline::FrameEmit::Current;
                }
                if is_full_rollback {
                    self.effective_status = backend::TransactionStatus::Idle;
                    return pipeline::FrameEmit::Current;
                }
                let is_write_dml = match cmd_kind {
                    command_tag::CommandKind::Copy { .. } => {
                        !matches!(copy_direction, CopyDirection::CopyOut)
                    }
                    other => other.is_dml_write(),
                };
                if is_write_dml && matches!(self.effective_status, backend::TransactionStatus::Idle)
                {
                    self.boundary = CommitBoundary::Buffered {
                        kind: BufferedKind::AutocommitDml,
                        frames: vec![frame.clone()],
                        fingerprint: cmd_fp,
                        isolation: pre_cmd_isolation,
                    };
                    return pipeline::FrameEmit::None;
                }

                pipeline::FrameEmit::Current
            }
        }
    }

    fn buffer_if_pending(&mut self, frame: &frame::RawFrame) -> pipeline::FrameEmit {
        match &mut self.boundary {
            CommitBoundary::Buffered { frames, .. } => {
                frames.push(frame.clone());
                pipeline::FrameEmit::None
            }
            CommitBoundary::Observing | CommitBoundary::InExplicitTx => {
                pipeline::FrameEmit::Current
            }
        }
    }

    fn into_buffered_frames(self) -> Vec<frame::RawFrame> {
        match self.boundary {
            CommitBoundary::Buffered { frames, .. } => frames,
            CommitBoundary::Observing | CommitBoundary::InExplicitTx => Vec::new(),
        }
    }

    fn take_site_and_frames(
        &mut self,
        status: backend::TransactionStatus,
    ) -> (
        Option<fault::SiteKind>,
        Option<trace::SqlFingerprint>,
        Option<fault::IsolationLevel>,
        Vec<frame::RawFrame>,
    ) {
        let old = std::mem::replace(&mut self.boundary, CommitBoundary::Observing);

        match old {
            CommitBoundary::Buffered {
                kind,
                frames,
                fingerprint,
                isolation,
            } => {
                let site = match kind {
                    BufferedKind::Commit => Some(fault::SiteKind::CommitBoundary),
                    BufferedKind::AutocommitDml => {
                        matches!(status, backend::TransactionStatus::Idle)
                            .then_some(fault::SiteKind::AutocommitDml)
                    }
                };
                (site, fingerprint, isolation, frames)
            }
            CommitBoundary::Observing | CommitBoundary::InExplicitTx => {
                (None, None, None, Vec::new())
            }
        }
    }

    const fn tx_transition(&self, status: backend::TransactionStatus) -> broker::StepTxTransition {
        match (self.activity, status) {
            (TxActivity::Normal | TxActivity::CommandSeen, _) => broker::StepTxTransition::Normal,
            (TxActivity::Ended, backend::TransactionStatus::Idle) => {
                broker::StepTxTransition::TxEnded
            }
            (TxActivity::Ended, _) | (TxActivity::Ambiguous, _) => {
                broker::StepTxTransition::Ambiguous
            }
        }
    }
}

/// Per-unit tracking state owned while a client execution unit is in flight.
pub(super) struct ClientUnit {
    pub(super) protocol: UnitProtocol,
    pub(super) step_ownership: StepOwnership,
    pub(super) rfq_disposition: RfqDisposition,
    pub(super) tx: UnitTxTracker,
    pub(super) wait_probe: WaitProbe,
    pub(super) wire_signals: broker::UnitWireSignals,
    pub(super) last_sql_fingerprint: Option<trace::SqlFingerprint>,
}

impl ClientUnit {
    pub(super) fn new(
        protocol: UnitProtocol,
        tx_status: backend::TransactionStatus,
        step_ownership: StepOwnership,
        rfq_disposition: RfqDisposition,
        wait_probe: WaitProbe,
    ) -> Self {
        let last_sql_fingerprint = protocol.peek_fingerprint();

        Self {
            protocol,
            step_ownership,
            rfq_disposition,
            tx: UnitTxTracker::new(tx_status),
            wait_probe,
            wire_signals: broker::UnitWireSignals::new(tx_status),
            last_sql_fingerprint,
        }
    }

    pub(super) const fn armed_poll_delay(&self) -> Option<Duration> {
        match self.wait_probe {
            WaitProbe::Disarmed => None,
            WaitProbe::Armed { next_delay } => Some(next_delay),
        }
    }

    pub(super) const fn set_poll_delay(&mut self, next_delay: Duration) {
        if matches!(self.wait_probe, WaitProbe::Armed { .. }) {
            self.wait_probe = WaitProbe::Armed { next_delay };
        }
    }

    /// Records that the backend started a `COPY ... FROM STDIN` (`CopyInResponse`).
    pub(super) const fn record_copy_in(&mut self) {
        self.tx.copy_direction = CopyDirection::CopyIn;
    }

    /// Records that the backend started a `COPY ... TO STDOUT` (`CopyOutResponse`).
    pub(super) const fn record_copy_out(&mut self) {
        self.tx.copy_direction = CopyDirection::CopyOut;
    }

    pub(super) fn record_command_complete(
        &mut self,
        cmd_kind: command_tag::CommandKind,
        effects: &[sql_scan::StmtEffect],
        frame: &frame::RawFrame,
        pre_cmd_isolation: Option<fault::IsolationLevel>,
    ) -> pipeline::FrameEmit {
        self.wire_signals
            .record_command(observer::CommandBucket::from_command_kind(cmd_kind));
        let cmd_fp = self.protocol.pop_fingerprint();
        if cmd_fp.is_some() {
            self.last_sql_fingerprint = cmd_fp;
        }

        let is_rollback_to_savepoint = effects
            .iter()
            .any(|effect| matches!(effect, sql_scan::StmtEffect::RollbackToSavepoint(_)));
        let is_rollback_and_chain = effects.iter().any(|effect| {
            matches!(
                effect,
                sql_scan::StmtEffect::EndTransaction(sql_scan::EndTxKind::RollbackAndChain)
            )
        });
        let is_full_rollback = matches!(cmd_kind, command_tag::CommandKind::Rollback)
            && !is_rollback_to_savepoint
            && !is_rollback_and_chain;

        let ends_tx = cmd_kind.is_commit()
            || (matches!(cmd_kind, command_tag::CommandKind::Rollback)
                && !is_rollback_to_savepoint);
        self.tx.activity = match (self.tx.activity, ends_tx) {
            (TxActivity::Normal | TxActivity::CommandSeen, false) => TxActivity::CommandSeen,
            (TxActivity::Normal, true) => TxActivity::Ended,
            (TxActivity::CommandSeen | TxActivity::Ended | TxActivity::Ambiguous, _) => {
                TxActivity::Ambiguous
            }
        };

        self.tx
            .advance_boundary(cmd_kind, is_full_rollback, cmd_fp, pre_cmd_isolation, frame)
    }

    pub(super) fn record_error(
        &mut self,
        sqlstate: Option<sqlstate::SqlState>,
    ) -> Option<Vec<frame::RawFrame>> {
        self.tx.copy_direction = CopyDirection::None;
        if let Some(failed_fp) = self.protocol.peek_fingerprint_slot() {
            self.last_sql_fingerprint = failed_fp;
        }
        self.protocol.clear_extended_fingerprints();
        if let Some(code) = sqlstate {
            self.wire_signals.record_sqlstate(code);
        }
        if matches!(self.tx.activity, TxActivity::Ended) {
            self.tx.activity = TxActivity::Ambiguous;
        }

        if matches!(self.tx.effective_status, backend::TransactionStatus::Idle)
            && matches!(
                self.tx.boundary,
                CommitBoundary::Buffered {
                    kind: BufferedKind::AutocommitDml,
                    ..
                }
            )
        {
            let old = std::mem::replace(&mut self.tx.boundary, CommitBoundary::Observing);
            if let CommitBoundary::Buffered { frames, .. } = old {
                return Some(frames);
            }
        }

        None
    }

    pub(super) fn buffer_if_pending(&mut self, frame: &frame::RawFrame) -> pipeline::FrameEmit {
        self.tx.buffer_if_pending(frame)
    }

    pub(super) fn into_buffered_frames_and_signals(
        self,
    ) -> (Vec<frame::RawFrame>, broker::UnitWireSignals) {
        (self.tx.into_buffered_frames(), self.wire_signals)
    }

    pub(super) fn take_site_and_frames(
        &mut self,
        status: backend::TransactionStatus,
    ) -> (
        Option<fault::SiteKind>,
        Option<trace::SqlFingerprint>,
        Option<fault::IsolationLevel>,
        Vec<frame::RawFrame>,
    ) {
        self.tx.take_site_and_frames(status)
    }

    pub(super) const fn tx_transition(
        &self,
        status: backend::TransactionStatus,
    ) -> broker::StepTxTransition {
        self.tx.tx_transition(status)
    }
}

/// Entry queued in FIFO order awaiting its matching backend `ReadyForQuery`.
pub(super) enum InFlightUnit {
    Client(ClientUnit),
    InternalSync {
        buffered_frames: Vec<frame::RawFrame>,
        wire_signals: broker::UnitWireSignals,
    },
}

impl InFlightUnit {
    #[cfg(debug_assertions)]
    pub(super) const fn is_synced(&self) -> bool {
        match self {
            Self::Client(unit) => unit.protocol.is_synced(),
            Self::InternalSync { .. } => true,
        }
    }

    pub(super) fn wire_signals_mut(&mut self) -> &mut broker::UnitWireSignals {
        match self {
            Self::Client(unit) => &mut unit.wire_signals,
            Self::InternalSync { wire_signals, .. } => wire_signals,
        }
    }
}

/// FIFO queue of in-flight execution units and internal sync barriers awaiting `ReadyForQuery`.
pub(super) struct UnitQueue {
    entries: VecDeque<InFlightUnit>,
}

impl UnitQueue {
    pub(super) const fn new() -> Self {
        Self {
            entries: VecDeque::new(),
        }
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    pub(super) fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    pub(super) fn front_mut(&mut self) -> Option<&mut InFlightUnit> {
        self.entries.front_mut()
    }

    pub(super) fn back(&self) -> Option<&InFlightUnit> {
        self.entries.back()
    }

    pub(super) fn push_back(&mut self, unit: InFlightUnit) {
        self.entries.push_back(unit);
    }

    pub(super) fn pop_front(&mut self) -> Option<InFlightUnit> {
        self.entries.pop_front()
    }

    pub(super) fn pop_back(&mut self) -> Option<InFlightUnit> {
        self.entries.pop_back()
    }

    pub(super) fn clear(&mut self) {
        self.entries.clear();
    }

    pub(super) fn iter(&self) -> impl Iterator<Item = &InFlightUnit> {
        self.entries.iter()
    }

    pub(super) fn extended_batch_grant(&self) -> ExtendedBatchGrant {
        if matches!(
            self.entries.back(),
            Some(InFlightUnit::Client(client_unit))
                if client_unit.protocol.is_unsynced_extended()
                    && matches!(client_unit.step_ownership, StepOwnership::BrokerGranted)
        ) {
            return ExtendedBatchGrant::Held;
        }

        ExtendedBatchGrant::NotHeld
    }

    pub(super) fn armed_poll_delay(&self) -> Option<Duration> {
        match self.entries.front() {
            Some(InFlightUnit::Client(client_unit)) => client_unit.armed_poll_delay(),
            Some(InFlightUnit::InternalSync { .. }) | None => None,
        }
    }

    pub(super) fn set_poll_delay(&mut self, next_delay: Duration) {
        if let Some(InFlightUnit::Client(client_unit)) = self.entries.front_mut() {
            client_unit.set_poll_delay(next_delay);
        }
    }

    pub(super) fn disarm_probe(&mut self) {
        if let Some(InFlightUnit::Client(client_unit)) = self.entries.front_mut() {
            client_unit.wait_probe = WaitProbe::Disarmed;
        }
    }

    pub(super) fn record_extended_execute(
        &mut self,
        tx_status: backend::TransactionStatus,
        ownership: StepOwnership,
        wait_probe: WaitProbe,
        sql_fingerprint: Option<trace::SqlFingerprint>,
    ) {
        if let Some(InFlightUnit::Client(client_unit)) = self.entries.back_mut()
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

        let client_unit = ClientUnit::new(
            UnitProtocol::extended(UnitSyncState::Unsynced, sql_fingerprint),
            tx_status,
            ownership,
            RfqDisposition::Forward,
            wait_probe,
        );
        self.entries.push_back(InFlightUnit::Client(client_unit));
    }

    pub(super) fn finish_extended_sync(&mut self, tx_status: backend::TransactionStatus) {
        if let Some(InFlightUnit::Client(client_unit)) = self.entries.back_mut()
            && client_unit.protocol.is_unsynced_extended()
        {
            client_unit.protocol.mark_synced();
            return;
        }

        self.entries.push_back(InFlightUnit::Client(ClientUnit::new(
            UnitProtocol::extended_empty_synced(),
            tx_status,
            StepOwnership::Ungranted,
            RfqDisposition::Forward,
            WaitProbe::Disarmed,
        )));
    }

    pub(super) fn pop_ready_for_query(
        &mut self,
        status: backend::TransactionStatus,
    ) -> Option<InFlightUnit> {
        let popped = self.entries.pop_front()?;

        if let Some(next) = self.entries.front_mut() {
            match next {
                InFlightUnit::Client(client_unit) => {
                    client_unit.tx.effective_status = status;
                    client_unit.wire_signals.reset_tx_status(status);
                }
                InFlightUnit::InternalSync { wire_signals, .. } => {
                    wire_signals.reset_tx_status(status);
                }
            }
        }

        Some(popped)
    }

    pub(super) fn buffer_or_forward(&mut self, frame: &frame::RawFrame) -> pipeline::FrameEmit {
        if let Some(InFlightUnit::Client(client_unit)) = self.entries.front_mut() {
            return client_unit.buffer_if_pending(frame);
        }

        pipeline::FrameEmit::Current
    }

    pub(super) fn finalize_client_unit(
        mut client_unit: ClientUnit,
        pid: Option<cancel::BackendPid>,
        status: backend::TransactionStatus,
        frame: &frame::RawFrame,
        pre_rfq_isolation: Option<fault::IsolationLevel>,
    ) -> pipeline::BackendOutcome {
        let (site_kind, sql_fingerprint, site_isolation, mut pass_through_frames) =
            client_unit.take_site_and_frames(status);
        let tx_transition = client_unit.tx_transition(status);
        let mut wire_signals = std::mem::take(&mut client_unit.wire_signals);
        wire_signals.finish_at(status);

        let disposition = match client_unit.step_ownership {
            StepOwnership::BrokerGranted => {
                pipeline::UnitDisposition::BrokerGranted(broker::StepCompletion {
                    pid,
                    tx_status: status,
                    tx_transition,
                    wire_signals,
                    sql_fingerprint: sql_fingerprint.or(client_unit.last_sql_fingerprint),
                })
            }
            StepOwnership::Ungranted => pipeline::UnitDisposition::Ungranted(wire_signals),
        };

        if let Some(kind) = site_kind {
            if matches!(client_unit.rfq_disposition, RfqDisposition::Forward) {
                pass_through_frames.push(frame.clone());
            }

            return pipeline::BackendOutcome::CommitSite(Box::new(pipeline::CommitSiteEvent {
                site: pipeline::FaultSiteContext {
                    kind,
                    sql_fingerprint,
                    isolation: site_isolation.or(pre_rfq_isolation),
                },
                pass_through_frames,
                disposition,
            }));
        }

        let disposition = match disposition {
            granted @ pipeline::UnitDisposition::BrokerGranted(_) => Some(granted),
            pipeline::UnitDisposition::Ungranted(signals) => {
                (!signals.is_empty()).then_some(pipeline::UnitDisposition::Ungranted(signals))
            }
        };

        let emit = match (pass_through_frames.is_empty(), client_unit.rfq_disposition) {
            (true, RfqDisposition::Forward) => pipeline::FrameEmit::Current,
            (true, RfqDisposition::Swallow) => pipeline::FrameEmit::None,
            (false, RfqDisposition::Forward) => {
                pipeline::FrameEmit::FlushThenCurrent(pass_through_frames)
            }
            (false, RfqDisposition::Swallow) => pipeline::FrameEmit::FlushOnly(pass_through_frames),
        };

        let drain = match client_unit.rfq_disposition {
            RfqDisposition::Swallow => pipeline::DrainSignal::InjectedSwallowed,
            RfqDisposition::Forward => pipeline::DrainSignal::None,
        };

        pipeline::BackendOutcome::Continue {
            emit,
            disposition,
            drain,
        }
    }
}
