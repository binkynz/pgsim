//! Top-level error types for `pgsim` simulation, worker callbacks, and shrinking runs.

use std::num::TryFromIntError;

use pgsim_core::{error as core_error, ids};
use thiserror::Error;

/// Convenience boxed thread-safe error alias for simulation callbacks and examples.
pub type BoxError = Box<dyn std::error::Error + Send + Sync>;

/// Convenience result alias using [`BoxError`].
pub type BoxResult<T> = Result<T, BoxError>;

/// Error returned by a [`crate::scenario::Scenario`] worker closure.
///
/// Implements [`From`] for common error types so worker closures can use `?` and return `Ok(())`
/// without turbofish annotations.
#[derive(Debug, Error)]
#[error("{0}")]
pub struct WorkerError(BoxError);

impl From<SimError> for WorkerError {
    fn from(err: SimError) -> Self {
        Self(Box::new(err))
    }
}

#[cfg(feature = "tokio-postgres")]
impl From<tokio_postgres::Error> for WorkerError {
    fn from(err: tokio_postgres::Error) -> Self {
        Self(Box::new(err))
    }
}

impl From<core_error::CoreError> for WorkerError {
    fn from(err: core_error::CoreError) -> Self {
        Self(Box::new(err))
    }
}

impl From<pgsim_proxy::error::ProxyError> for WorkerError {
    fn from(err: pgsim_proxy::error::ProxyError) -> Self {
        Self(Box::new(err))
    }
}

impl From<std::io::Error> for WorkerError {
    fn from(err: std::io::Error) -> Self {
        Self(Box::new(err))
    }
}

impl From<TryFromIntError> for WorkerError {
    fn from(err: TryFromIntError) -> Self {
        Self(Box::new(err))
    }
}

impl From<BoxError> for WorkerError {
    fn from(err: BoxError) -> Self {
        Self(err)
    }
}

impl From<String> for WorkerError {
    fn from(msg: String) -> Self {
        Self(BoxError::from(msg))
    }
}

impl From<&str> for WorkerError {
    fn from(msg: &str) -> Self {
        Self(BoxError::from(msg))
    }
}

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
    /// Runs driven via `SimBuilder` or `Scenario::replay` surface the same condition wrapped in
    /// [`Self::Proxy`] (`CoreError::ScheduleDiverged`); use [`Self::is_schedule_diverged`] to
    /// match uniformly across entry points.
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
    /// Low-level [`crate::sim::SimBuilder`] was started without registering at least one worker.
    #[error("no workers registered for simulation")]
    NoWorkersRegistered,
    /// The same worker ID was registered more than once on a builder or scenario.
    #[error("duplicate worker id {0}")]
    DuplicateWorker(ids::WorkerId),
    /// A worker returned an application error while worker errors were configured to fail.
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
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay`.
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
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay`.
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
