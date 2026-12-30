//! Top-level error types for `pgsim` simulation and shrinking runs.

use pgsim_core::{error as core_error, ids};
use thiserror::Error;

/// Convenience boxed thread-safe error alias for simulation callbacks and examples.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Convenience result alias using [`BoxError`].
pub type BoxResult<T> = Result<T, BoxError>;

/// Top-level error returned by `pgsim` simulation runs.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum SimError {
    /// Proxy I/O, control-connection, or backend-teardown error.
    #[error(transparent)]
    Proxy(#[from] pgsim_proxy::error::ProxyError),
    /// Core scheduler, choice, or trace error.
    #[error(transparent)]
    Core(#[from] core_error::CoreError),
    /// Execution diverged from its forced DPOR prefix under fail-fast divergence policy.
    ///
    /// Runs driven via `SimBuilder` or `Scenario::replay_trace` surface the same condition
    /// wrapped in [`Self::Proxy`] (`CoreError::ScheduleDiverged`); use
    /// [`Self::is_schedule_diverged`] to match uniformly across entry points.
    #[error("schedule diverged; expected worker {expected:?}")]
    ScheduleDiverged {
        /// Worker expected by the forced prefix, if any.
        expected: Option<ids::WorkerId>,
    },
    /// PostgreSQL client error returned by `tokio-postgres` helpers.
    #[cfg(feature = "tokio-postgres")]
    #[error(transparent)]
    Postgres(#[from] tokio_postgres::Error),
    /// A worker future panicked while executing.
    #[error("worker {worker} panicked: {detail}")]
    WorkerPanicked {
        /// Worker identifier.
        worker: ids::WorkerId,
        /// Panic join error description.
        detail: String,
    },
    /// Simulation was started without registering at least one worker.
    #[error("no workers registered for simulation")]
    NoWorkersRegistered,
    /// A builder configuration bound or option was invalid (for example, `0` where `>= 1` is required).
    #[error("invalid configuration for `{parameter}`: {detail}")]
    InvalidConfig {
        /// Name of the invalid parameter.
        parameter: &'static str,
        /// Human-readable validation reason.
        detail: &'static str,
    },
    /// The same worker ID was registered more than once on a builder.
    #[error("duplicate worker id {0}")]
    DuplicateWorker(ids::WorkerId),
    /// A worker returned an application error during [`crate::scenario::Scenario::run`].
    #[error("worker {worker} failed: {message}")]
    WorkerFailed {
        /// Worker identifier that reported failure.
        worker: ids::WorkerId,
        /// Application error message returned by the worker closure.
        message: String,
    },
    /// An invariant check closure returned an application error (`BoxError`).
    #[error("invariant check failed: {0}")]
    Check(#[source] BoxError),
    /// Local trace file I/O failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

impl SimError {
    /// Returns `true` if this error represents a schedule-divergence condition regardless of
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay_trace`.
    #[must_use]
    pub const fn is_schedule_diverged(&self) -> bool {
        matches!(
            self,
            Self::ScheduleDiverged { .. }
                | Self::Core(core_error::CoreError::ScheduleDiverged { .. })
                | Self::Proxy(pgsim_proxy::error::ProxyError::Core(
                    core_error::CoreError::ScheduleDiverged { .. }
                ))
        )
    }

    /// Returns `true` if this error represents a choice-oracle divergence condition regardless of
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay_trace`.
    #[must_use]
    pub const fn is_choice_diverged(&self) -> bool {
        matches!(
            self,
            Self::Core(core_error::CoreError::ChoiceDiverged { .. })
                | Self::Proxy(pgsim_proxy::error::ProxyError::Core(
                    core_error::CoreError::ChoiceDiverged { .. }
                ))
        )
    }
}

impl From<crate::explore::ExploreError<Self>> for SimError {
    fn from(err: crate::explore::ExploreError<Self>) -> Self {
        match err {
            crate::explore::ExploreError::ScheduleDiverged { expected } => {
                Self::ScheduleDiverged { expected }
            }
            crate::explore::ExploreError::ChoiceDiverged(core_err) => Self::Core(core_err),
            crate::explore::ExploreError::Run(sim_err) => sim_err,
        }
    }
}

/// Error returned by [`crate::shrink::run`] parameterized over caller callback error `E`.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum ShrinkError<E> {
    /// The caller-supplied evaluation callback failed.
    #[error(transparent)]
    Eval(#[from] E),
    /// The underlying scenario shrinker yielded an unrecognized step variant.
    #[error("unexpected shrinker step")]
    UnexpectedShrinkStep,
}
