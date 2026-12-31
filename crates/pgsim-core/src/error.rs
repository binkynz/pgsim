//! Focused error type for `pgsim-core` scheduling, policy, lock-graph, and trace operations.

use thiserror::Error;

use crate::{choice, coordinator, ids};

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
    /// JSON encoding or decoding of a trace failed.
    #[error("trace codec error: {0}")]
    TraceCodec(String),
}
