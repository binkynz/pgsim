//! Bounded prepared-statement and portal metadata catalog mapping names to redacted SQL
//! fingerprints and transactional isolation effects.

use std::collections::{BTreeMap, VecDeque};

use pgsim_core::{fault, trace};
use pgwire_core::{backend, error as wire_error, frontend};

use super::super::{isolation, sql_scan};
use crate::error;

/// Maximum number of prepared statement names retained per connection.
pub(super) const MAX_TRACKED_STATEMENTS: usize = 1024;

/// Maximum number of bound portal names retained per connection.
pub(super) const MAX_TRACKED_PORTALS: usize = 1024;

/// Maximum number of unconfirmed catalog operations retained in FIFO order per connection.
const MAX_PENDING_OPS: usize = 4096;

/// Fixed-capacity FIFO map keyed by prepared statement or portal name.
pub(super) struct BoundedFifoMap<V> {
    entries: BTreeMap<String, V>,
    order: VecDeque<String>,
    capacity: usize,
}

impl<V> BoundedFifoMap<V> {
    const fn new(capacity: usize) -> Self {
        Self {
            entries: BTreeMap::new(),
            order: VecDeque::new(),
            capacity,
        }
    }

    pub(super) fn get(&self, name: &str) -> Option<&V> {
        self.entries.get(name)
    }

    #[cfg(not(test))]
    fn insert(&mut self, name: &str, value: V) {
        self.insert_inner(name, value);
    }

    #[cfg(test)]
    pub(super) fn insert(&mut self, name: &str, value: V) {
        self.insert_inner(name, value);
    }

    fn insert_inner(&mut self, name: &str, value: V) {
        if let Some(existing) = self.entries.get_mut(name) {
            *existing = value;
            return;
        }

        if self.capacity == 0 {
            return;
        }

        if self.entries.len() >= self.capacity
            && let Some(oldest) = self.order.pop_front()
        {
            self.entries.remove(&oldest);
        }

        let key = name.to_owned();
        self.entries.insert(key.clone(), value);
        self.order.push_back(key);
    }

    fn remove(&mut self, name: &str) {
        if self.entries.remove(name).is_some()
            && let Some(pos) = self.order.iter().position(|existing| existing == name)
        {
            self.order.remove(pos);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.order.clear();
    }

    #[cfg(test)]
    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }
}

/// Unified prepared statement / portal metadata without raw SQL retention.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::connection) struct PreparedMeta {
    pub(super) fingerprint: trace::SqlFingerprint,
    pub(super) tx_control: fault::TxControlSite,
    pub(super) effects: Vec<sql_scan::StmtEffect>,
}

enum LookupTarget<'a> {
    Portal(&'a str),
    Statement(&'a str),
}

pub(super) enum PendingOp {
    Parse {
        statement: String,
        meta: PreparedMeta,
    },
    Bind {
        portal: String,
        statement: String,
    },
    Execute {
        effects: Vec<sql_scan::StmtEffect>,
    },
    Close {
        kind: frontend::TargetKind,
        name: String,
    },
    SimpleQuery {
        statements: VecDeque<Vec<sql_scan::StmtEffect>>,
    },
    /// Legacy fast-path `FunctionCall` (`'F'`), which ends in `ReadyForQuery` without closing
    /// the unnamed statement or portal.
    FunctionCall,
    SyncBoundary,
}

/// Unified bounded catalog mapping statement/portal names to redacted fingerprints and effects.
pub(super) struct PreparedCatalog {
    pub(super) statements: BoundedFifoMap<PreparedMeta>,
    pub(super) portals: BoundedFifoMap<PreparedMeta>,
    pub(super) pending: VecDeque<PendingOp>,
}

impl PreparedCatalog {
    pub(super) const fn new() -> Self {
        Self {
            statements: BoundedFifoMap::new(MAX_TRACKED_STATEMENTS),
            portals: BoundedFifoMap::new(MAX_TRACKED_PORTALS),
            pending: VecDeque::new(),
        }
    }

    pub(super) fn push_pending(&mut self, op: PendingOp) -> Result<(), error::ProxyError> {
        if self.pending.len() >= MAX_PENDING_OPS {
            return Err(error::ProxyError::Wire(
                wire_error::WireError::PipelineTooDeep {
                    depth: self.pending.len().saturating_add(1),
                    limit: MAX_PENDING_OPS,
                },
            ));
        }

        self.pending.push_back(op);
        Ok(())
    }

    pub(super) fn resolve_portal(&self, portal_name: &str) -> Option<PreparedMeta> {
        let mut target = LookupTarget::Portal(portal_name);

        for op in self.pending.iter().rev() {
            target = match (target, op) {
                (LookupTarget::Portal(p), PendingOp::Bind { portal, statement }) if portal == p => {
                    LookupTarget::Statement(statement.as_str())
                }
                (
                    LookupTarget::Portal(p),
                    PendingOp::Close {
                        kind: frontend::TargetKind::Portal,
                        name,
                    },
                ) if name == p => return None,
                (
                    LookupTarget::Portal(""),
                    PendingOp::SimpleQuery { .. } | PendingOp::SyncBoundary,
                ) => {
                    return None;
                }
                (LookupTarget::Statement(s), PendingOp::Parse { statement, meta })
                    if statement == s =>
                {
                    return Some(meta.clone());
                }
                (
                    LookupTarget::Statement(s),
                    PendingOp::Close {
                        kind: frontend::TargetKind::Statement,
                        name,
                    },
                ) if name == s => return None,
                (LookupTarget::Statement(""), PendingOp::SimpleQuery { .. }) => return None,
                (current, _) => current,
            };
        }

        match target {
            LookupTarget::Portal(p) => self.portals.get(p).cloned(),
            LookupTarget::Statement(s) => self.statements.get(s).cloned(),
        }
    }

    pub(super) fn preview_pending_state(
        &self,
        base: isolation::TxIsolationState,
    ) -> isolation::TxIsolationState {
        let mut preview = base;

        for op in &self.pending {
            match op {
                PendingOp::SimpleQuery { statements } => {
                    let multi = statements.len() > 1;
                    for stmt in statements {
                        preview.apply_effects(stmt, multi);
                    }
                }
                PendingOp::Execute { effects } => {
                    preview.apply_effects(effects, false);
                }
                PendingOp::Parse { .. }
                | PendingOp::Bind { .. }
                | PendingOp::Close { .. }
                | PendingOp::FunctionCall
                | PendingOp::SyncBoundary => {}
            }
        }

        preview
    }

    pub(super) fn on_parse_complete(&mut self) {
        if let Some(PendingOp::Parse { statement, meta }) =
            self.pop_if(|op| matches!(op, PendingOp::Parse { .. }))
        {
            self.statements.insert(&statement, meta);
        }
    }

    pub(super) fn on_bind_complete(&mut self) {
        if let Some(PendingOp::Bind { portal, statement }) =
            self.pop_if(|op| matches!(op, PendingOp::Bind { .. }))
        {
            if let Some(meta) = self.statements.get(&statement).cloned() {
                self.portals.insert(&portal, meta);
            } else {
                self.portals.remove(&portal);
            }
        }
    }

    pub(super) fn on_close_complete(&mut self) {
        if let Some(PendingOp::Close { kind, name }) =
            self.pop_if(|op| matches!(op, PendingOp::Close { .. }))
        {
            match kind {
                frontend::TargetKind::Statement => self.statements.remove(&name),
                frontend::TargetKind::Portal => self.portals.remove(&name),
                _ => {}
            }
        }
    }

    pub(super) fn pop_next_command_effects(&mut self) -> (Vec<sql_scan::StmtEffect>, bool) {
        if let Some(PendingOp::SimpleQuery { statements }) = self.pending.front_mut() {
            let stmt = statements.pop_front().unwrap_or_default();
            let remaining = !statements.is_empty();
            return (stmt, remaining);
        }

        if let Some(PendingOp::Execute { effects }) =
            self.pop_if(|op| matches!(op, PendingOp::Execute { .. }))
        {
            return (effects, false);
        }

        (Vec::new(), false)
    }

    pub(super) fn discard_next_execution(&mut self) {
        if let Some(PendingOp::SimpleQuery { statements }) = self.pending.front_mut() {
            let _ = statements.pop_front();
            return;
        }

        let _ = self.pop_if(|op| matches!(op, PendingOp::Execute { .. }));
    }

    pub(super) fn on_error(&mut self) -> bool {
        while let Some(front) = self.pending.front_mut() {
            if matches!(front, PendingOp::SyncBoundary | PendingOp::FunctionCall) {
                return false;
            }
            if let PendingOp::SimpleQuery { statements } = front {
                statements.clear();
                return true;
            }
            let _ = self.pending.pop_front();
        }

        false
    }

    pub(super) fn on_ready_for_query(&mut self, status: backend::TransactionStatus) {
        while let Some(op) = self.pending.pop_front() {
            match op {
                PendingOp::SimpleQuery { .. } => {
                    self.statements.remove("");
                    self.portals.remove("");
                    break;
                }
                PendingOp::FunctionCall => {
                    break;
                }
                PendingOp::SyncBoundary => {
                    self.portals.remove("");
                    break;
                }
                PendingOp::Parse { .. }
                | PendingOp::Bind { .. }
                | PendingOp::Execute { .. }
                | PendingOp::Close { .. } => {}
            }
        }

        if matches!(status, backend::TransactionStatus::Idle) {
            self.portals.clear();
        }
    }

    fn pop_if(&mut self, pred: impl FnOnce(&PendingOp) -> bool) -> Option<PendingOp> {
        let front = self.pending.front()?;

        pred(front).then(|| self.pending.pop_front()).flatten()
    }
}
