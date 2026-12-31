//! Fault action enums, injector trait, index-based plans, and declarative fault rules.

use std::num::NonZeroUsize;

use serde::{Deserialize, Serialize};

use crate::{error, fault, ids, trace};

/// Action returned by a [`FaultInjector`] when a worker reaches a [`fault::FaultSite`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum FaultAction {
    /// Forward the traffic without fault injection.
    PassThrough,
    /// Execute a server-side PL/pgSQL `RAISE EXCEPTION` for the given [`fault::SqlStateFault`].
    InjectSqlState(fault::SqlStateFault),
    /// Forward `CommandComplete`, then emit TCP RST (`SO_LINGER(0)`) before replying to client.
    RstAfterCommandComplete,
    /// Close client and backend connections cleanly and wait for backend teardown.
    DisconnectAndTerminate,
}

impl FaultAction {
    /// Returns the canonical [`fault::FaultKind`] corresponding to this action, if any.
    #[must_use]
    pub const fn fault_kind(self) -> Option<fault::FaultKind> {
        match self {
            Self::PassThrough => None,
            Self::RstAfterCommandComplete => Some(fault::FaultKind::AmbiguousCommit),
            Self::DisconnectAndTerminate => Some(fault::FaultKind::Disconnect),
            Self::InjectSqlState(fault) => Some(fault.fault_kind()),
        }
    }

    /// Narrows this action to the subset structurally valid at
    /// [`fault::SiteKind::ExecutableQuery`] sites.
    ///
    /// Returns `None` for [`Self::RstAfterCommandComplete`], which is valid only at commit or
    /// autocommit DML boundaries.
    #[must_use]
    pub const fn for_executable(self) -> Option<ExecutableFaultAction> {
        match self {
            Self::PassThrough => Some(ExecutableFaultAction::PassThrough),
            Self::InjectSqlState(fault) => Some(ExecutableFaultAction::InjectSqlState(fault)),
            Self::DisconnectAndTerminate => Some(ExecutableFaultAction::Disconnect),
            Self::RstAfterCommandComplete => None,
        }
    }

    /// Narrows this action to the subset structurally valid at
    /// [`fault::SiteKind::CommitBoundary`] and [`fault::SiteKind::AutocommitDml`] sites.
    ///
    /// Returns `None` for [`Self::InjectSqlState`], which is valid only at executable query sites.
    #[must_use]
    pub const fn for_commit(self) -> Option<CommitFaultAction> {
        match self {
            Self::PassThrough => Some(CommitFaultAction::PassThrough),
            Self::RstAfterCommandComplete => Some(CommitFaultAction::RstAfterCommandComplete),
            Self::DisconnectAndTerminate => Some(CommitFaultAction::Disconnect),
            Self::InjectSqlState(_) => None,
        }
    }

    /// Converts a [`fault::FaultKind`] into its corresponding [`FaultAction`].
    pub(super) const fn from_kind(kind: fault::FaultKind) -> Self {
        match kind {
            fault::FaultKind::AmbiguousCommit => Self::RstAfterCommandComplete,
            fault::FaultKind::Disconnect => Self::DisconnectAndTerminate,
            fault::FaultKind::SerializationFailure => {
                Self::InjectSqlState(fault::SqlStateFault::SerializationFailure)
            }
            fault::FaultKind::DeadlockDetected => {
                Self::InjectSqlState(fault::SqlStateFault::DeadlockDetected)
            }
            fault::FaultKind::LockNotAvailable => {
                Self::InjectSqlState(fault::SqlStateFault::LockNotAvailable)
            }
            fault::FaultKind::StatementTimeout => {
                Self::InjectSqlState(fault::SqlStateFault::StatementTimeout)
            }
            fault::FaultKind::ReadOnlyTransaction => {
                Self::InjectSqlState(fault::SqlStateFault::ReadOnlyTransaction)
            }
        }
    }
}

/// Fault action subset structurally valid at [`fault::SiteKind::ExecutableQuery`] sites.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExecutableFaultAction {
    /// Forward the executable query without fault injection.
    PassThrough,
    /// Execute a server-side PL/pgSQL `RAISE EXCEPTION` for the given [`fault::SqlStateFault`].
    InjectSqlState(fault::SqlStateFault),
    /// Close client and backend connections cleanly and wait for backend teardown.
    Disconnect,
}

impl ExecutableFaultAction {
    /// Returns the canonical [`fault::FaultKind`] corresponding to this action, if any.
    #[must_use]
    pub const fn fault_kind(self) -> Option<fault::FaultKind> {
        match self {
            Self::PassThrough => None,
            Self::InjectSqlState(fault) => Some(fault.fault_kind()),
            Self::Disconnect => Some(fault::FaultKind::Disconnect),
        }
    }
}

/// Fault action subset structurally valid at [`fault::SiteKind::CommitBoundary`] and
/// [`fault::SiteKind::AutocommitDml`] sites.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum CommitFaultAction {
    /// Forward the commit or autocommit completion without fault injection.
    PassThrough,
    /// Forward `CommandComplete`, then emit TCP RST (`SO_LINGER(0)`) before replying to client.
    RstAfterCommandComplete,
    /// Close client and backend connections cleanly and wait for backend teardown.
    Disconnect,
}

impl CommitFaultAction {
    /// Returns the canonical [`fault::FaultKind`] corresponding to this action, if any.
    #[must_use]
    pub const fn fault_kind(self) -> Option<fault::FaultKind> {
        match self {
            Self::PassThrough => None,
            Self::RstAfterCommandComplete => Some(fault::FaultKind::AmbiguousCommit),
            Self::Disconnect => Some(fault::FaultKind::Disconnect),
        }
    }
}

/// Strategy evaluating whether to inject a fault when a worker reaches a [`fault::FaultSite`].
pub trait FaultInjector {
    /// Evaluates the action to take at `site` under the active `isolation` level.
    fn evaluate(
        &mut self,
        site: &fault::FaultSite,
        isolation: fault::IsolationLevel,
    ) -> FaultAction;
}

impl<T: FaultInjector + ?Sized> FaultInjector for &mut T {
    fn evaluate(
        &mut self,
        site: &fault::FaultSite,
        isolation: fault::IsolationLevel,
    ) -> FaultAction {
        (**self).evaluate(site, isolation)
    }
}

impl<T: FaultInjector + ?Sized> FaultInjector for Box<T> {
    fn evaluate(
        &mut self,
        site: &fault::FaultSite,
        isolation: fault::IsolationLevel,
    ) -> FaultAction {
        (**self).evaluate(site, isolation)
    }
}

/// Zero-sized fault injector that passes every site through untouched.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct NoFaults;

impl FaultInjector for NoFaults {
    fn evaluate(
        &mut self,
        _site: &fault::FaultSite,
        _isolation: fault::IsolationLevel,
    ) -> FaultAction {
        FaultAction::PassThrough
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum PlanSlotState {
    Pending,
    Consumed,
}

/// Deterministic fault injector firing each [`fault::ScheduledFault`] at most once.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FaultPlan {
    faults: Vec<fault::ScheduledFault>,
    states: Vec<PlanSlotState>,
    policy: fault::FaultPolicy,
}

impl FaultPlan {
    /// Creates a fault plan from scheduled faults and a gating policy.
    #[must_use]
    pub fn new(faults: Vec<fault::ScheduledFault>, policy: fault::FaultPolicy) -> Self {
        let states = vec![PlanSlotState::Pending; faults.len()];

        Self {
            faults,
            states,
            policy,
        }
    }

    /// Creates a single-fault plan.
    #[must_use]
    pub fn single(fault: fault::ScheduledFault, policy: fault::FaultPolicy) -> Self {
        Self::new(vec![fault], policy)
    }

    /// Returns the scheduled faults carried by this plan.
    #[must_use]
    pub fn faults(&self) -> &[fault::ScheduledFault] {
        &self.faults
    }

    /// Returns the isolation gating policy associated with this plan.
    #[must_use]
    pub const fn policy(&self) -> fault::FaultPolicy {
        self.policy
    }

    /// Returns the number of scheduled faults already evaluated and consumed.
    #[must_use]
    pub fn fired_count(&self) -> usize {
        self.states
            .iter()
            .filter(|state| matches!(state, PlanSlotState::Consumed))
            .count()
    }

    /// Clears fired markers so the plan can be replayed from the beginning.
    pub fn reset(&mut self) {
        self.states.fill(PlanSlotState::Pending);
    }
}

impl FaultInjector for FaultPlan {
    fn evaluate(
        &mut self,
        site: &fault::FaultSite,
        isolation: fault::IsolationLevel,
    ) -> FaultAction {
        let Some((scheduled, state)) =
            self.faults
                .iter()
                .zip(self.states.iter_mut())
                .find(|(f, state)| {
                    matches!(state, PlanSlotState::Pending)
                        && f.worker == site.worker
                        && f.site_index == site.index
                })
        else {
            return FaultAction::PassThrough;
        };

        *state = PlanSlotState::Consumed;

        if matches!(
            self.policy.permits_at(scheduled.kind, site, isolation),
            fault::FaultPermission::Denied
        ) {
            return FaultAction::PassThrough;
        }

        FaultAction::from_kind(scheduled.kind)
    }
}

/// Declarative fault-injection rule matching candidate sites without brittle `SiteIndex` counts.
///
/// Unspecified matchers (`None`) act as wildcards. Each rule fires at most once when its
/// 1-based match occurrence (defaulting to `1`) is reached, subject to [`fault::FaultPolicy`] and
/// [`fault::SiteKind::allows`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct FaultRule {
    /// Optional target worker identifier.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub worker: Option<ids::WorkerId>,
    /// Optional wire boundary kind matcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub site_kind: Option<fault::SiteKind>,
    /// Optional redacted SQL fingerprint matcher.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql_fingerprint: Option<trace::SqlFingerprint>,
    /// Optional 1-based match occurrence at which this rule fires (defaults to `1`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub occurrence: Option<NonZeroUsize>,
    /// Fault class to inject when this rule triggers.
    pub kind: fault::FaultKind,
}

impl FaultRule {
    /// Creates a rule injecting `kind` on the first matching site.
    #[must_use]
    pub const fn new(kind: fault::FaultKind) -> Self {
        Self {
            worker: None,
            site_kind: None,
            sql_fingerprint: None,
            occurrence: None,
            kind,
        }
    }

    /// Restricts this rule to sites traversed by `worker`.
    #[must_use]
    pub fn with_worker(mut self, worker: impl Into<ids::WorkerId>) -> Self {
        self.worker = Some(worker.into());
        self
    }

    /// Restricts this rule to sites with the given [`fault::SiteKind`].
    #[must_use]
    pub const fn with_site_kind(mut self, site_kind: fault::SiteKind) -> Self {
        self.site_kind = Some(site_kind);
        self
    }

    /// Restricts this rule to sites carrying `sql_fingerprint`.
    #[must_use]
    pub const fn with_fingerprint(mut self, sql_fingerprint: trace::SqlFingerprint) -> Self {
        self.sql_fingerprint = Some(sql_fingerprint);
        self
    }

    /// Restricts this rule to sites matching the redacted fingerprint of `sql`.
    #[must_use]
    pub fn on_sql(self, sql: &str) -> Self {
        self.with_fingerprint(trace::SqlFingerprint::from_sql(sql))
    }

    /// Fires on the given 1-based matching occurrence instead of the first match.
    #[must_use]
    pub const fn with_occurrence(mut self, occurrence: NonZeroUsize) -> Self {
        self.occurrence = Some(occurrence);
        self
    }

    /// Fires on the given 1-based matching occurrence instead of the first match.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidOccurrence`] if `occurrence` is zero.
    pub fn try_with_occurrence(self, occurrence: usize) -> Result<Self, error::CoreError> {
        let non_zero = NonZeroUsize::new(occurrence)
            .ok_or(error::CoreError::InvalidOccurrence { value: occurrence })?;

        Ok(self.with_occurrence(non_zero))
    }

    /// Returns `true` when `site` satisfies every populated matcher on this rule.
    #[must_use]
    pub fn matches_site(&self, site: &fault::FaultSite) -> bool {
        if let Some(worker) = self.worker
            && site.worker != worker
        {
            return false;
        }

        if let Some(site_kind) = self.site_kind
            && site.kind != site_kind
        {
            return false;
        }

        if let Some(fp) = self.sql_fingerprint
            && site.sql_fingerprint != Some(fp)
        {
            return false;
        }

        true
    }

    /// Returns the effective 1-based occurrence target (`1` when unset).
    #[must_use]
    pub fn target_occurrence(&self) -> usize {
        self.occurrence.map_or(1, NonZeroUsize::get)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuleSlotState {
    Armed { matches: usize },
    Fired,
}

/// Deterministic fault injector evaluating declarative [`FaultRule`]s with per-rule counters.
///
/// Enforces [`fault::FaultPolicy`] isolation gating and [`fault::SiteKind::allows`] identically to
/// [`FaultPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RuleFaultInjector {
    rules: Vec<FaultRule>,
    states: Vec<RuleSlotState>,
    policy: fault::FaultPolicy,
}

impl RuleFaultInjector {
    /// Creates a rule-based fault injector with the given rules and isolation gating policy.
    #[must_use]
    pub fn new(rules: Vec<FaultRule>, policy: fault::FaultPolicy) -> Self {
        let states = vec![RuleSlotState::Armed { matches: 0 }; rules.len()];

        Self {
            rules,
            states,
            policy,
        }
    }

    /// Returns the declarative rules carried by this injector.
    #[must_use]
    pub fn rules(&self) -> &[FaultRule] {
        &self.rules
    }

    /// Returns the isolation gating policy associated with this injector.
    #[must_use]
    pub const fn policy(&self) -> fault::FaultPolicy {
        self.policy
    }

    /// Returns the number of rules that have reached their target occurrence and fired.
    #[must_use]
    pub fn fired_count(&self) -> usize {
        self.states
            .iter()
            .filter(|state| matches!(state, RuleSlotState::Fired))
            .count()
    }

    /// Clears match counters and fired markers so the injector can be replayed.
    pub fn reset(&mut self) {
        self.states.fill(RuleSlotState::Armed { matches: 0 });
    }
}

impl FaultInjector for RuleFaultInjector {
    fn evaluate(
        &mut self,
        site: &fault::FaultSite,
        isolation: fault::IsolationLevel,
    ) -> FaultAction {
        let mut selected: Option<FaultAction> = None;

        for (rule, state) in self.rules.iter().zip(self.states.iter_mut()) {
            let RuleSlotState::Armed { matches } = state else {
                continue;
            };

            if !site.kind.allows(rule.kind) || !rule.matches_site(site) {
                continue;
            }

            let target = rule.target_occurrence();
            let next_count = matches.saturating_add(1);

            // Always advance matching rules so rule order never alters occurrence counts. When an
            // earlier rule already fired on this site, defer firing this rule to the next match.
            *matches = next_count;

            if next_count < target || selected.is_some() {
                continue;
            }

            *state = RuleSlotState::Fired;

            if matches!(
                self.policy.permits_at(rule.kind, site, isolation),
                fault::FaultPermission::Allowed
            ) {
                selected = Some(FaultAction::from_kind(rule.kind));
            }
        }

        selected.unwrap_or(FaultAction::PassThrough)
    }
}
