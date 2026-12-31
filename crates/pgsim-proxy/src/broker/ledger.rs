//! Append-only simulation run ledger recording candidate fault sites, fired faults, deduplicated
//! deadlocks, choice decisions, step access footprints, and wire coverage for
//! [`super::BrokerOutcome`].

use pgsim_core::{
    choice, error as core_error, fault, ids, lock_graph,
    observer::{self, Observer as _},
    policy,
    policy::dpor::dependence,
    trace,
};
use pgwire_core::backend;

use crate::{broker, error};

/// Monotonic log pairing recorded `any()` choices with the next available [`choice::ChoiceIndex`].
struct ChoiceLog {
    decisions: Vec<choice::ChoiceDecision>,
    next_index: Option<choice::ChoiceIndex>,
}

impl ChoiceLog {
    const fn new() -> Self {
        Self {
            decisions: Vec::new(),
            next_index: Some(choice::ChoiceIndex::ZERO),
        }
    }

    fn peek_next_index(&self) -> Result<choice::ChoiceIndex, error::ProxyError> {
        self.next_index
            .ok_or_else(|| core_error::CoreError::ChoiceIndexOverflow.into())
    }

    fn record(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
        value: choice::ChoiceValue,
    ) -> Result<choice::ChoiceDecision, error::ProxyError> {
        let index = self
            .next_index
            .ok_or(core_error::CoreError::ChoiceIndexOverflow)?;
        let decision = choice::ChoiceDecision::new(index, worker, domain, value)?;

        self.next_index = index.next().ok();
        self.decisions.push(decision);

        Ok(decision)
    }

    fn into_decisions(self) -> Vec<choice::ChoiceDecision> {
        self.decisions
    }
}

/// Purely append-only accumulator for non-trace simulation metadata produced during one run.
pub(super) struct RunLedger {
    sites: observer::BaselineSiteCollector,
    faults_fired: Vec<fault::ScheduledFault>,
    deadlocks: Vec<lock_graph::WaitCycle>,
    choices: ChoiceLog,
    step_accesses: Vec<dependence::StepAccessRecord>,
    coverage: observer::CoverageCollector,
}

impl RunLedger {
    pub(super) fn new() -> Self {
        Self {
            sites: observer::BaselineSiteCollector::new(),
            faults_fired: Vec::new(),
            deadlocks: Vec::new(),
            choices: ChoiceLog::new(),
            step_accesses: Vec::new(),
            coverage: observer::CoverageCollector::new(),
        }
    }

    pub(super) fn record_site_with_context(
        &mut self,
        worker: ids::WorkerId,
        kind: fault::SiteKind,
        sql_fingerprint: Option<trace::SqlFingerprint>,
        isolation: Option<fault::IsolationLevel>,
        tx_control: fault::TxControlSite,
    ) -> Result<fault::FaultSite, error::ProxyError> {
        Ok(self.sites.record_site_with_metadata(
            worker,
            kind,
            sql_fingerprint,
            isolation,
            tx_control,
        )?)
    }

    pub(super) fn record_fault(&mut self, site: &fault::FaultSite, kind: fault::FaultKind) {
        self.faults_fired.push(fault::ScheduledFault {
            worker: site.worker,
            site_index: site.index,
            kind,
        });
    }

    /// Inserts `cycle` if not already recorded in the outcome ledger.
    pub(super) fn record_deadlock(&mut self, cycle: &lock_graph::WaitCycle) {
        if !self.deadlocks.contains(cycle) {
            self.deadlocks.push(cycle.clone());
        }
    }

    /// Returns the next available [`choice::ChoiceIndex`] without advancing ledger state.
    pub(super) fn peek_next_choice_index(&self) -> Result<choice::ChoiceIndex, error::ProxyError> {
        self.choices.peek_next_index()
    }

    /// Validates and records a choice decision with the next monotonic [`choice::ChoiceIndex`].
    pub(super) fn record_choice(
        &mut self,
        worker: ids::WorkerId,
        domain: choice::ChoiceDomain,
        value: choice::ChoiceValue,
    ) -> Result<choice::ChoiceDecision, error::ProxyError> {
        self.choices.record(worker, domain, value)
    }

    /// Computes and appends the effective access footprint for a completed step given the owning
    /// connection's previously held open-transaction locks (`prev_tx_locks`).
    ///
    /// Returns `(effective_step_footprint, next_tx_locks_for_conn)`.
    pub(super) fn record_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        completion: &broker::StepCompletion,
        prev_tx_locks: Option<dependence::AccessFootprint>,
        snapshot: dependence::AccessFootprint,
    ) -> (
        dependence::AccessFootprint,
        Option<dependence::AccessFootprint>,
    ) {
        if completion.pid.is_none() {
            let opaque = dependence::AccessFootprint::opaque();

            self.step_accesses.push(dependence::StepAccessRecord {
                step,
                worker,
                access: opaque.clone(),
            });

            return (opaque, None);
        }

        let in_tx = !matches!(completion.tx_status, backend::TransactionStatus::Idle);
        let (effective, next_locks) =
            Self::merge_step_locks(in_tx, completion.tx_transition, prev_tx_locks, snapshot);

        self.step_accesses.push(dependence::StepAccessRecord {
            step,
            worker,
            access: effective.clone(),
        });

        (effective, next_locks)
    }

    /// Appends the access footprint produced by a scheduled external side-effect step.
    pub(super) fn record_external_step_access(
        &mut self,
        step: ids::StepIndex,
        worker: ids::WorkerId,
        access: dependence::AccessFootprint,
    ) {
        self.step_accesses.push(dependence::StepAccessRecord {
            step,
            worker,
            access,
        });
    }

    fn merge_step_locks(
        in_tx: bool,
        tx_transition: broker::StepTxTransition,
        prev: Option<dependence::AccessFootprint>,
        snapshot: dependence::AccessFootprint,
    ) -> (
        dependence::AccessFootprint,
        Option<dependence::AccessFootprint>,
    ) {
        if snapshot.is_opaque() {
            // Session-scoped advisory locks survive transaction boundaries and Idle, so an Opaque
            // observation must stay cached until a later non-opaque snapshot.
            return (dependence::AccessFootprint::opaque(), Some(snapshot));
        }

        let retained = (!snapshot.is_empty()).then_some(snapshot.clone());

        match tx_transition {
            broker::StepTxTransition::Ambiguous => {
                (dependence::AccessFootprint::opaque(), retained)
            }
            broker::StepTxTransition::TxEnded if !in_tx && snapshot.is_empty() => (
                prev.unwrap_or_else(dependence::AccessFootprint::opaque),
                None,
            ),
            broker::StepTxTransition::TxEnded => (dependence::AccessFootprint::opaque(), retained),
            broker::StepTxTransition::Normal if !in_tx => {
                (dependence::AccessFootprint::opaque(), retained)
            }
            broker::StepTxTransition::Normal => {
                let mut merged = snapshot;

                if let Some(held) = &prev {
                    merged.merge(held);
                }

                (merged, retained)
            }
        }
    }

    /// Records a directed wait-for edge between two managed workers.
    pub(super) fn record_wait_edge(&mut self, waiter: ids::WorkerId, blocker: ids::WorkerId) {
        self.coverage.record_wait_edge(waiter, blocker);
    }

    /// Records wire-level coverage signals collected across one execution unit.
    pub(super) fn record_wire_signals(&mut self, signals: &broker::UnitWireSignals) {
        for &bucket in signals.commands() {
            self.coverage.record_command_bucket(bucket);
        }

        for &sqlstate in signals.sqlstates() {
            self.coverage.record_sqlstate(sqlstate);
        }

        if signals.tx_from() != signals.tx_to() {
            self.coverage
                .record_tx_transition(signals.tx_from(), signals.tx_to());
        }
    }

    pub(super) fn into_outcome(
        mut self,
        recorder: observer::TraceRecorder,
        seed: ids::Seed,
        mode: policy::ExplorationMode,
        workers: Vec<ids::WorkerId>,
        final_step: ids::StepIndex,
    ) -> Result<broker::BrokerOutcome, error::ProxyError> {
        let recorded_trace = recorder.into_trace(seed, mode, workers, self.faults_fired.clone())?;

        for event in recorded_trace.events() {
            self.coverage.on_event(event);
        }

        Ok(broker::BrokerOutcome::new(
            recorded_trace,
            broker::RunArtifacts {
                observed_sites: self.sites.into_sites(),
                faults_fired: self.faults_fired,
                deadlocks: self.deadlocks,
                choices: self.choices.into_decisions(),
                step_accesses: self.step_accesses,
                coverage: self.coverage.into_snapshot(),
                final_step,
            },
        ))
    }
}

#[cfg(test)]
mod tests {
    use pgwire_core::cancel;

    use super::*;

    fn lock_fp(oid: u32, mode: dependence::PgLockMode) -> dependence::AccessFootprint {
        dependence::AccessFootprint::from_locks([dependence::RelationLock {
            relation: dependence::RelationOid(oid),
            mode,
            grant: dependence::LockGrantState::Granted,
        }])
    }

    fn completion(
        pid: cancel::BackendPid,
        tx_status: backend::TransactionStatus,
        tx_transition: broker::StepTxTransition,
    ) -> broker::StepCompletion {
        broker::StepCompletion {
            pid: Some(pid),
            tx_status,
            tx_transition,
            wire_signals: broker::UnitWireSignals::default(),
            sql_fingerprint: None,
        }
    }

    #[test]
    fn merge_step_locks_isolates_sibling_commits() {
        let mut ledger = RunLedger::new();
        let w1 = ids::WorkerId(1);
        let pid_a = cancel::BackendPid(10);
        let pid_b = cancel::BackendPid(20);
        let as_a = lock_fp(100, dependence::PgLockMode::AccessShare);
        let re_b = lock_fp(200, dependence::PgLockMode::RowExclusive);
        let s0 = ids::StepIndex::ZERO;
        let s1 = s0.next().unwrap();
        let s2 = s1.next().unwrap();
        let s3 = s2.next().unwrap();

        let (fp0, locks_a) = ledger.record_step_access(
            s0,
            w1,
            &completion(
                pid_a,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            None,
            as_a.clone(),
        );
        assert_eq!(fp0, as_a);

        let (fp1, locks_b) = ledger.record_step_access(
            s1,
            w1,
            &completion(
                pid_b,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            None,
            re_b.clone(),
        );
        assert_eq!(fp1, re_b);

        let (fp2, locks_b) = ledger.record_step_access(
            s2,
            w1,
            &completion(
                pid_b,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::TxEnded,
            ),
            locks_b,
            dependence::AccessFootprint::empty(),
        );
        assert_eq!(fp2, re_b);
        assert!(locks_b.is_none());

        let (fp3, locks_a) = ledger.record_step_access(
            s3,
            w1,
            &completion(
                pid_a,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::TxEnded,
            ),
            locks_a,
            dependence::AccessFootprint::empty(),
        );
        assert_eq!(fp3, as_a);
        assert!(locks_a.is_none());
    }

    #[test]
    fn autocommit_and_ambiguous_transitions_fall_back_to_opaque_without_leaking() {
        let mut ledger = RunLedger::new();
        let w1 = ids::WorkerId(1);
        let pid_a = cancel::BackendPid(10);
        let pid_b = cancel::BackendPid(20);
        let re_a = lock_fp(100, dependence::PgLockMode::RowExclusive);
        let as_b = lock_fp(200, dependence::PgLockMode::AccessShare);
        let s0 = ids::StepIndex::ZERO;
        let s1 = s0.next().unwrap();
        let s2 = s1.next().unwrap();
        let s3 = s2.next().unwrap();

        let (autocommit, locks_b) = ledger.record_step_access(
            s0,
            w1,
            &completion(
                pid_b,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::Normal,
            ),
            None,
            dependence::AccessFootprint::empty(),
        );
        assert!(autocommit.is_opaque());
        assert!(locks_b.is_none());

        let (_, locks_a) = ledger.record_step_access(
            s1,
            w1,
            &completion(
                pid_a,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            None,
            re_a,
        );
        let (restart, locks_a) = ledger.record_step_access(
            s2,
            w1,
            &completion(
                pid_a,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Ambiguous,
            ),
            locks_a,
            as_b.clone(),
        );
        assert!(restart.is_opaque());

        let (commit_new, locks_a) = ledger.record_step_access(
            s3,
            w1,
            &completion(
                pid_a,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::TxEnded,
            ),
            locks_a,
            dependence::AccessFootprint::empty(),
        );
        assert_eq!(commit_new, as_b);
        assert!(locks_a.is_none());
    }

    #[test]
    fn session_advisory_locks_and_idle_opaque_persist_conservatively() {
        let mut ledger = RunLedger::new();
        let w1 = ids::WorkerId(1);
        let pid = cancel::BackendPid(40);
        let adv_fp = dependence::AccessFootprint::from_relation_and_advisory_locks(
            std::iter::empty(),
            [dependence::AdvisoryLock {
                key: dependence::AdvisoryLockKey::BigInt(9),
                mode: dependence::AdvisoryLockMode::Exclusive,
                grant: dependence::LockGrantState::Granted,
            }],
        );
        let s0 = ids::StepIndex::ZERO;
        let s1 = s0.next().unwrap();
        let s2 = s1.next().unwrap();
        let s3 = s2.next().unwrap();

        let (fp0, locks) = ledger.record_step_access(
            s0,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            None,
            adv_fp.clone(),
        );
        assert_eq!(fp0, adv_fp);

        let (fp1, locks) = ledger.record_step_access(
            s1,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::TxEnded,
            ),
            locks,
            adv_fp.clone(),
        );
        assert!(fp1.is_opaque());

        let (fp2, locks) = ledger.record_step_access(
            s2,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::Normal,
            ),
            locks,
            adv_fp.clone(),
        );
        assert!(fp2.is_opaque());

        let (fp3, locks) = ledger.record_step_access(
            s3,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            locks,
            dependence::AccessFootprint::empty(),
        );
        assert_eq!(fp3, adv_fp);
        assert!(locks.is_none());

        let (idle_opaque, locks) = ledger.record_step_access(
            s0,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::Idle,
                broker::StepTxTransition::Normal,
            ),
            None,
            dependence::AccessFootprint::opaque(),
        );
        assert!(idle_opaque.is_opaque());

        let (after_opaque, locks) = ledger.record_step_access(
            s1,
            w1,
            &completion(
                pid,
                backend::TransactionStatus::InTransaction,
                broker::StepTxTransition::Normal,
            ),
            locks,
            dependence::AccessFootprint::empty(),
        );
        assert!(after_opaque.is_opaque());
        assert!(locks.is_none());
    }
}
