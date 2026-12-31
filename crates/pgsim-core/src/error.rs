//! Focused error type for `pgsim-core` scheduling, policy, lock-graph, and trace operations.

use thiserror::Error;

use crate::{choice, coordinator, effect, ids, trace};

/// Errors produced by `pgsim-core` scheduling, validation, or trace codec operations.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
#[non_exhaustive]
pub enum CoreError {
    /// An operation referenced a worker that was not registered in the active scenario.
    #[error("unknown worker id {0}")]
    UnknownWorker(ids::WorkerId),
    /// A worker ID was registered more than once in the same scenario or trace.
    #[error("duplicate worker id {0}")]
    DuplicateWorker(ids::WorkerId),
    /// A configured yield budget was zero.
    #[error("invalid yield budget {value} (expected >= 1)")]
    InvalidYieldBudget {
        /// Requested consecutive-step yield budget.
        value: usize,
    },
    /// A configured fault-rule occurrence count was zero.
    #[error("invalid fault occurrence {value} (expected >= 1)")]
    InvalidOccurrence {
        /// Requested 1-based match occurrence.
        value: usize,
    },
    /// A yield budget string could not be parsed as a non-negative integer.
    #[error("invalid yield budget `{raw}`: {reason}")]
    InvalidYieldBudgetParse {
        /// Raw input string.
        raw: String,
        /// Explanation of why parsing failed.
        reason: String,
    },
    /// A configured estimated step count was zero.
    #[error("invalid estimated steps {value} (expected >= 1)")]
    InvalidEstimatedSteps {
        /// Requested estimated step count.
        value: u64,
    },
    /// A worker lifecycle transition was illegal for its current state.
    #[error("cannot perform {action} on worker {worker} in state {state}")]
    InvalidWorkerState {
        /// Target worker identifier.
        worker: ids::WorkerId,
        /// Current worker state.
        state: coordinator::WorkerState,
        /// Rejected transition action.
        action: coordinator::WorkerAction,
    },
    /// An operation required at least one worker but received an empty set.
    #[error("worker set must not be empty")]
    EmptyWorkerSet,
    /// A [`crate::fault::FaultSet`] was constructed with zero fault kinds.
    #[error("fault set must not be empty")]
    EmptyFaultSet,
    /// A wait-for cycle was constructed with zero workers.
    #[error("wait cycle must not be empty")]
    EmptyWaitCycle,
    /// A wait-for cycle contained a single worker waiting on itself.
    #[error("wait cycle cannot contain self-wait on worker {worker}")]
    SelfWaitCycle {
        /// Worker waiting on itself.
        worker: ids::WorkerId,
    },
    /// A wait-for cycle repeated the same worker more than once.
    #[error("wait cycle contains duplicate worker {worker}")]
    DuplicateWaitCycleWorker {
        /// Repeated worker identifier.
        worker: ids::WorkerId,
    },
    /// A lock-wait observation listed a worker as blocking itself.
    #[error("worker {worker} cannot block on itself")]
    SelfBlockingEdge {
        /// Worker that appeared in its own blocker set.
        worker: ids::WorkerId,
    },
    /// A scheduling policy selected a worker that is not currently runnable.
    #[error("policy returned non-runnable worker {worker}")]
    InvalidPolicyChoice {
        /// Worker ID returned by the policy.
        worker: ids::WorkerId,
    },
    /// A scripted schedule diverged from runnable workers or ran out of steps.
    #[error("scripted schedule diverged (expected runnable worker {expected:?})")]
    ScheduleDiverged {
        /// Next scripted worker ID, or `None` when the script was exhausted.
        expected: Option<ids::WorkerId>,
    },
    /// Advancing [`ids::StepIndex`] would overflow `u64::MAX`.
    #[error("step index overflow")]
    StepOverflow,
    /// Advancing [`ids::SiteIndex`] would overflow `u32::MAX`.
    #[error("site index overflow")]
    SiteOverflow,
    /// A choice domain was constructed with length zero.
    #[error("choice domain length must be at least 1")]
    EmptyChoiceDomain,
    /// A choice value fell outside `0..domain_len`.
    #[error("choice value {value} out of bounds for domain length {domain_len}")]
    ChoiceOutOfBounds {
        /// Rejected zero-based choice value.
        value: usize,
        /// Non-zero domain cardinality.
        domain_len: usize,
    },
    /// Advancing [`choice::ChoiceIndex`] would overflow `u32::MAX`.
    #[error("choice index overflow")]
    ChoiceIndexOverflow,
    /// A replay choice oracle diverged from the requested index, worker, or domain.
    #[error("choice oracle diverged at index {index}")]
    ChoiceDiverged {
        /// Sequential choice index where divergence occurred.
        index: choice::ChoiceIndex,
    },
    /// A choice tape divergence depth exceeded its forced prefix length.
    #[error("choice tape divergence depth {divergence_depth} exceeds prefix length {prefix_len}")]
    InvalidChoiceDivergenceDepth {
        /// Requested divergence depth.
        divergence_depth: usize,
        /// Length of the forced choice prefix.
        prefix_len: usize,
    },
    /// Every runnable worker at a DPOR decision step belonged to the active sleep set.
    #[error("all runnable workers are in the DPOR sleep set")]
    SleepSetPruned,
    /// A DPOR execution reached its configured per-run step limit.
    #[error("DPOR run exceeded max_steps limit of {max_steps}")]
    MaxStepsExceeded {
        /// Configured per-run step limit.
        max_steps: usize,
    },
    /// A serialized trace declared a format version unsupported by this crate.
    #[error("unsupported trace format version {found} (expected {expected})")]
    UnsupportedTraceVersion {
        /// Version number present in the input.
        found: u32,
        /// Version number supported by this build.
        expected: u32,
    },
    /// A string could not be parsed as a known fault kind.
    #[error(
        "unknown fault kind `{raw}` (expected ambiguous_commit, serialization_failure, deadlock_detected, lock_not_available, statement_timeout, read_only_transaction, or disconnect)"
    )]
    InvalidFaultKind {
        /// Unrecognized fault kind string.
        raw: String,
    },
    /// A string could not be parsed as a known isolation level.
    #[error(
        "unknown isolation level `{raw}` (expected read uncommitted, read committed, repeatable read, or serializable)"
    )]
    InvalidIsolationLevel {
        /// Unrecognized isolation level string.
        raw: String,
    },
    /// A string could not be parsed as a known PostgreSQL lock mode name.
    #[error("unknown PostgreSQL lock mode `{raw}`")]
    InvalidLockMode {
        /// Unrecognized lock mode string.
        raw: String,
    },
    /// A string could not be parsed as a scheduled fault (`w<id>:<site>:<kind>`).
    #[error("invalid scheduled fault `{raw}`: {reason}")]
    InvalidScheduledFault {
        /// Raw input string.
        raw: String,
        /// Explanation of why parsing failed.
        reason: &'static str,
    },
    /// A string could not be parsed as a hexadecimal 64-bit SQL fingerprint.
    #[error("invalid SQL fingerprint `{raw}`: {reason}")]
    InvalidSqlFingerprint {
        /// Raw input string.
        raw: String,
        /// Explanation of why parsing failed.
        reason: &'static str,
    },
    /// A checkpoint label failed validation (empty, too long, or contains ASCII control chars).
    #[error("invalid checkpoint label: {reason}")]
    InvalidCheckpointLabel {
        /// Explanation of why validation failed.
        reason: &'static str,
    },
    /// An external effect label failed validation (empty, too long, or contains ASCII control chars).
    #[error("invalid effect label: {reason}")]
    InvalidEffectLabel {
        /// Explanation of why validation failed.
        reason: &'static str,
    },
    /// Step metadata recorded an external fault without an accompanying external effect label.
    #[error("step metadata recorded external_fault `{fault}` without external_effect")]
    OrphanExternalFault {
        /// Injected external fault lacking an effect label.
        fault: effect::ExternalFault,
    },
    /// A string could not be parsed as a known external side-effect fault class.
    #[error("unknown external fault `{raw}` (expected timeout, unavailable, or ambiguous_outcome)")]
    InvalidExternalFault {
        /// Unrecognized external fault string.
        raw: String,
    },
    /// A string could not be parsed as a scheduled external fault specification.
    #[error("invalid external fault spec `{raw}`: {reason}")]
    InvalidExternalFaultSpec {
        /// Raw input string.
        raw: String,
        /// Explanation of why parsing failed.
        reason: &'static str,
    },
    /// A serialized relation lock entry carried an empty lock-mode set.
    #[error("relation lock entry {relation} must have a non-empty mode set")]
    EmptyRelationLockModes {
        /// PostgreSQL relation OID (`pg_class.oid`).
        relation: u32,
    },
    /// A serialized advisory lock entry carried an empty lock-mode set.
    #[error("advisory lock entry adv:{classid}:{objid}:{objsubid} must have a non-empty mode set")]
    EmptyAdvisoryLockModes {
        /// High 32-bit advisory lock key namespace (`pg_locks.classid`).
        classid: u32,
        /// Low 32-bit advisory lock key identifier (`pg_locks.objid`).
        objid: u32,
        /// Advisory lock key encoding tag (`pg_locks.objsubid`).
        objsubid: i16,
    },
    /// A serialized advisory lock map contained the same key more than once.
    #[error("duplicate advisory lock entry adv:{classid}:{objid}:{objsubid}")]
    DuplicateAdvisoryLockKey {
        /// High 32-bit advisory lock key namespace (`pg_locks.classid`).
        classid: u32,
        /// Low 32-bit advisory lock key identifier (`pg_locks.objid`).
        objid: u32,
        /// Advisory lock key encoding tag (`pg_locks.objsubid`).
        objsubid: i16,
    },
    /// A virtual clock timestamp fell outside supported UTC bounds (`1970..=9999`).
    #[error("invalid virtual clock timestamp {micros}us")]
    InvalidTimestamp {
        /// Rejected timestamp in microseconds since the Unix epoch.
        micros: i64,
    },
    /// Converting a duration or seconds/milliseconds value into [`crate::clock::ClockDelta`]
    /// overflowed `u64` microseconds.
    #[error("virtual clock delta overflow")]
    ClockDeltaOverflow,
    /// Advancing the virtual clock exceeded [`crate::clock::MAX_SIM_TIMESTAMP_MICROS`].
    #[error("virtual clock timestamp overflow")]
    ClockOverflow,
    /// A virtual-clock operation was requested while running in wall-clock mode.
    #[error("virtual clock is not enabled for this simulation")]
    ClockNotVirtual,
    /// An advisory lock `objsubid` was neither `1` (64-bit key) nor `2` (32-bit key pair).
    #[error("invalid PostgreSQL advisory lock objsubid {objsubid} (expected 1 or 2)")]
    InvalidAdvisoryLockSubid {
        /// Unrecognized `pg_locks.objsubid` value.
        objsubid: i16,
    },
    /// A string could not be parsed as a PostgreSQL advisory lock mode (`ShareLock` or
    /// `ExclusiveLock`).
    #[error("unknown PostgreSQL advisory lock mode `{raw}`")]
    InvalidAdvisoryLockMode {
        /// Unrecognized advisory lock mode string.
        raw: String,
    },
    /// A shrinker emitted a step variant incompatible with the caller's driving loop.
    #[error("unexpected shrink step")]
    UnexpectedShrinkStep,
    /// Structural validation of a trace diff record failed.
    #[error(transparent)]
    DiffValidation(#[from] trace::DiffValidationError),
    /// JSON encoding or decoding of a trace failed.
    #[error("trace codec error: {0}")]
    TraceCodec(String),
}
