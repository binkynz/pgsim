//! Transactional transaction/session isolation GUC state machine.
//!
//! Tracks active transaction overrides, session defaults, transactional `SET`/`RESET` rollback
//! snapshots, `AND CHAIN` continuations, and implicit multi-statement simple-query batches.

use pgsim_core::fault;
use pgwire_core::{backend, command_tag};

use super::sql_scan;

/// Whether execution is currently idle, inside an implicit multi-statement batch, or inside an
/// explicit transaction block, carrying the pre-scope session default snapshot when present.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum TxIsolationScope {
    /// Outside any explicit transaction block with no unsaved batch session mutation.
    #[default]
    Idle,
    /// Inside an implicit multi-statement simple query started while idle; reverts session
    /// default changes if an `ErrorResponse` aborts the implicit transaction.
    ImplicitBatch {
        saved_session: Option<fault::IsolationLevel>,
    },
    /// Inside an explicit transaction block; `saved_session` holds the pre-transaction session
    /// default to restore on `ROLLBACK`/`ABORT`, and `tx_default` holds the isolation level
    /// inherited by this transaction (preserved across `AND CHAIN` even if
    /// `default_transaction_isolation` changes mid-transaction).
    InTransaction {
        saved_session: Option<fault::IsolationLevel>,
        tx_default: Option<fault::IsolationLevel>,
        failed: bool,
    },
}

/// Maximum number of savepoint isolation snapshots retained per active transaction.
const MAX_SAVEPOINTS: usize = 64;

/// Isolation GUC values captured at a `SAVEPOINT` command.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct SavepointSnapshot {
    id: sql_scan::SavepointId,
    tx: Option<fault::IsolationLevel>,
    session: Option<fault::IsolationLevel>,
}

/// Snapshot-capable transaction and session isolation GUC state shared by live tracking and
/// read-only frontend site preview.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub(super) struct TxIsolationState {
    tx: Option<fault::IsolationLevel>,
    session: Option<fault::IsolationLevel>,
    scope: TxIsolationScope,
    savepoints: Vec<SavepointSnapshot>,
}

impl TxIsolationState {
    /// Creates an empty state with no active transaction or session override.
    pub(super) const fn new() -> Self {
        Self {
            tx: None,
            session: None,
            scope: TxIsolationScope::Idle,
            savepoints: Vec::new(),
        }
    }

    /// Returns the active transaction's effective isolation level.
    ///
    /// Inside an explicit transaction block without a transaction-local override, returns the
    /// default captured when the transaction started so mid-transaction
    /// `default_transaction_isolation` changes only apply to subsequent transactions.
    pub(super) const fn effective(&self) -> Option<fault::IsolationLevel> {
        match self.tx {
            Some(lvl) => Some(lvl),
            None => match self.scope {
                TxIsolationScope::InTransaction { tx_default, .. } => tx_default,
                TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => self.session,
            },
        }
    }

    /// Applies parsed SQL effects to this state without relying on a backend `CommandComplete`.
    pub(super) fn apply_effects(
        &mut self,
        effects: &[sql_scan::StmtEffect],
        multi_stmt_simple: bool,
    ) {
        for &effect in effects {
            match effect {
                sql_scan::StmtEffect::BeginWithoutIsolation => {
                    self.tx = None;
                    self.savepoints.clear();
                    let (saved, tx_default) = match self.scope {
                        TxIsolationScope::InTransaction {
                            saved_session,
                            tx_default,
                            ..
                        } => (saved_session, tx_default),
                        TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => {
                            (self.session, self.session)
                        }
                    };
                    self.scope = TxIsolationScope::InTransaction {
                        saved_session: saved,
                        tx_default,
                        failed: false,
                    };
                }
                sql_scan::StmtEffect::Change(sql_scan::IsolationChange::Transaction(lvl)) => {
                    self.tx = Some(lvl);
                }
                sql_scan::StmtEffect::Change(sql_scan::IsolationChange::ResetTransaction) => {
                    self.tx = None;
                }
                sql_scan::StmtEffect::Change(sql_scan::IsolationChange::SessionDefault(lvl)) => {
                    self.snapshot_session_before_mutation(multi_stmt_simple);
                    self.session = Some(lvl);
                }
                sql_scan::StmtEffect::Change(sql_scan::IsolationChange::ResetSessionDefault) => {
                    self.snapshot_session_before_mutation(multi_stmt_simple);
                    self.session = None;
                }
                sql_scan::StmtEffect::EndTransaction(kind) => self.end_transaction(kind),
                sql_scan::StmtEffect::Savepoint(id) => self.push_savepoint(id),
                sql_scan::StmtEffect::ReleaseSavepoint(id) => self.release_savepoint(id),
                sql_scan::StmtEffect::RollbackToSavepoint(id) => self.rollback_to_savepoint(id),
            }
        }
    }

    /// Applies a backend `CommandComplete` tag paired with its statement effects.
    pub(super) fn apply_command_complete(
        &mut self,
        tag_kind: command_tag::CommandKind,
        effects: &[sql_scan::StmtEffect],
        multi_stmt_simple: bool,
    ) {
        let rollback_savepoint = effects.iter().find_map(|effect| match effect {
            sql_scan::StmtEffect::RollbackToSavepoint(id) => Some(*id),
            _ => None,
        });
        let is_and_chain = effects.iter().any(|effect| {
            matches!(
                effect,
                sql_scan::StmtEffect::EndTransaction(
                    sql_scan::EndTxKind::CommitAndChain | sql_scan::EndTxKind::RollbackAndChain
                )
            )
        });

        match tag_kind {
            command_tag::CommandKind::Rollback => {
                if let Some(id) = rollback_savepoint {
                    self.rollback_to_savepoint(id);
                    return;
                }
                let kind = if is_and_chain {
                    sql_scan::EndTxKind::RollbackAndChain
                } else {
                    sql_scan::EndTxKind::Rollback
                };
                self.end_transaction(kind);
            }
            command_tag::CommandKind::Commit | command_tag::CommandKind::PrepareTransaction => {
                let kind = if is_and_chain {
                    sql_scan::EndTxKind::CommitAndChain
                } else {
                    sql_scan::EndTxKind::Commit
                };
                self.end_transaction(kind);
            }
            command_tag::CommandKind::Begin | command_tag::CommandKind::StartTransaction => {
                self.apply_effects(effects, false);
                let (saved, tx_default) = match self.scope {
                    TxIsolationScope::InTransaction {
                        saved_session,
                        tx_default,
                        ..
                    } => (saved_session, tx_default),
                    TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => {
                        (self.session, self.session)
                    }
                };
                self.scope = TxIsolationScope::InTransaction {
                    saved_session: saved,
                    tx_default,
                    failed: false,
                };
            }
            _ => {
                self.apply_effects(effects, multi_stmt_simple);
            }
        }
    }

    /// Reverts any session-level mutation performed inside an implicit simple-query batch when
    /// `ErrorResponse` aborts the batch.
    pub(super) fn on_simple_query_error(&mut self) {
        if let TxIsolationScope::ImplicitBatch { saved_session } = self.scope {
            self.session = saved_session;
            self.scope = TxIsolationScope::Idle;
        }
    }

    /// Reconciles transaction scope with the server-authoritative `ReadyForQuery` status.
    pub(super) fn on_ready_for_query(&mut self, status: backend::TransactionStatus) {
        match status {
            backend::TransactionStatus::Idle => {
                self.tx = None;
                self.savepoints.clear();
                if let TxIsolationScope::InTransaction { saved_session, .. } = self.scope {
                    self.session = saved_session;
                }
                self.scope = TxIsolationScope::Idle;
            }
            backend::TransactionStatus::InTransaction => match &mut self.scope {
                TxIsolationScope::InTransaction { failed, .. } => *failed = false,
                TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => {
                    self.scope = TxIsolationScope::InTransaction {
                        saved_session: self.session,
                        tx_default: self.session,
                        failed: false,
                    };
                }
            },
            backend::TransactionStatus::Failed => match &mut self.scope {
                TxIsolationScope::InTransaction { failed, .. } => *failed = true,
                TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => {
                    self.scope = TxIsolationScope::InTransaction {
                        saved_session: self.session,
                        tx_default: self.session,
                        failed: true,
                    };
                }
            },
            _ => {}
        }
    }

    fn push_savepoint(&mut self, id: sql_scan::SavepointId) {
        if self.savepoints.len() >= MAX_SAVEPOINTS {
            let _ = self.savepoints.remove(0);
        }
        self.savepoints.push(SavepointSnapshot {
            id,
            tx: self.tx,
            session: self.session,
        });
    }

    fn release_savepoint(&mut self, id: sql_scan::SavepointId) {
        if let Some(pos) = self.savepoints.iter().rposition(|sp| sp.id == id) {
            self.savepoints.truncate(pos);
        }
    }

    fn rollback_to_savepoint(&mut self, id: Option<sql_scan::SavepointId>) {
        let Some(id) = id else {
            return;
        };
        if let Some(pos) = self.savepoints.iter().rposition(|sp| sp.id == id) {
            let snap = self.savepoints[pos];
            self.tx = snap.tx;
            self.session = snap.session;
            self.savepoints.truncate(pos + 1);
        }
    }

    fn snapshot_session_before_mutation(&mut self, multi_stmt_simple: bool) {
        if multi_stmt_simple && matches!(self.scope, TxIsolationScope::Idle) {
            self.scope = TxIsolationScope::ImplicitBatch {
                saved_session: self.session,
            };
        }
    }

    fn end_transaction(&mut self, kind: sql_scan::EndTxKind) {
        self.savepoints.clear();
        match kind {
            sql_scan::EndTxKind::Commit => {
                self.tx = None;
                self.scope = TxIsolationScope::Idle;
            }
            sql_scan::EndTxKind::CommitAndChain => {
                let tx_default = match self.scope {
                    TxIsolationScope::InTransaction { tx_default, .. } => tx_default,
                    TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => self.session,
                };
                self.scope = TxIsolationScope::InTransaction {
                    saved_session: self.session,
                    tx_default,
                    failed: false,
                };
            }
            sql_scan::EndTxKind::Rollback => {
                self.tx = None;
                if let TxIsolationScope::InTransaction { saved_session, .. } = self.scope {
                    self.session = saved_session;
                }
                self.scope = TxIsolationScope::Idle;
            }
            sql_scan::EndTxKind::RollbackAndChain => {
                let tx_default = match self.scope {
                    TxIsolationScope::InTransaction {
                        saved_session,
                        tx_default,
                        failed,
                    } => {
                        self.session = saved_session;
                        if failed {
                            // PostgreSQL rolls back transactional GUCs when chaining out of an
                            // aborted transaction block, clearing any transaction override.
                            self.tx = None;
                        }
                        tx_default
                    }
                    TxIsolationScope::Idle | TxIsolationScope::ImplicitBatch { .. } => self.session,
                };
                self.scope = TxIsolationScope::InTransaction {
                    saved_session: self.session,
                    tx_default,
                    failed: false,
                };
            }
        }
    }
}

#[cfg(test)]
mod tests;
