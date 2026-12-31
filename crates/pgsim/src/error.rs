//! Top-level error types for `pgsim` simulation, worker callbacks, and shrinking runs.

use std::{num::TryFromIntError, path::PathBuf};

use pgsim_core::{choice, error as core_error, ids};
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

/// Focused error returned when loading a trace suite directory or one of its `.trace` files.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TraceSuiteLoadError {
    /// Reading or iterating the trace directory failed.
    #[error("failed to read trace directory `{}`: {source}", path.display())]
    DirIo {
        /// Path of the directory that could not be read.
        path: PathBuf,
        /// Underlying operating system I/O error.
        #[source]
        source: std::io::Error,
    },
    /// The trace directory contained no regular `.trace` files.
    #[error("trace suite directory `{}` contains no `.trace` files", dir.display())]
    EmptyDir {
        /// Directory path inspected for `.trace` files.
        dir: PathBuf,
    },
    /// A `.trace` directory entry had a filename that is not valid UTF-8.
    #[error("trace file `{}` has a non-UTF-8 filename", path.display())]
    NonUtf8FileName {
        /// Path of the `.trace` file whose filename could not be decoded as UTF-8.
        path: PathBuf,
    },
    /// Reading an individual `.trace` file failed.
    #[error("failed to read trace file `{}`: {source}", path.display())]
    FileIo {
        /// Path of the `.trace` file that could not be read.
        path: PathBuf,
        /// Underlying operating system I/O error.
        #[source]
        source: std::io::Error,
    },
    /// Decoding or validating an individual `.trace` file failed.
    #[error("invalid trace file `{}`: {source}", path.display())]
    InvalidTrace {
        /// Path of the malformed `.trace` file.
        path: PathBuf,
        /// Underlying core codec or validation error.
        #[source]
        source: core_error::CoreError,
    },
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
    /// A trace suite was constructed with no `.trace` entries.
    #[error("trace suite contains no `.trace` files")]
    EmptyTraceSuite,
    /// A trace suite entry failed `name` or `path` validation.
    #[error("invalid trace suite entry `{field}`: {reason}")]
    InvalidTraceSuiteEntry {
        /// Name of the invalid entry field (`name` or `path`).
        field: &'static str,
        /// Reason validation failed.
        reason: &'static str,
    },
    /// Reading or parsing a trace suite directory or `.trace` file failed.
    #[error(transparent)]
    TraceLoadFailed(#[from] TraceSuiteLoadError),
    /// Local trace file I/O failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
}

/// Expected worker metadata reported when execution diverges from a forced schedule prefix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct ScheduleDivergence {
    /// Worker expected by the forced prefix, if any.
    pub expected: Option<ids::WorkerId>,
}

impl SimError {
    /// Unwraps the underlying [`core_error::CoreError`] regardless of whether it originated from
    /// `pgsim-core` directly or wrapped inside [`Self::Proxy`].
    #[must_use]
    pub const fn as_core_error(&self) -> Option<&core_error::CoreError> {
        match self {
            Self::Core(err) | Self::Proxy(pgsim_proxy::error::ProxyError::Core(err)) => Some(err),
            _ => None,
        }
    }

    /// Returns `Some(divergence)` when this error represents a schedule-divergence condition
    /// regardless of whether it originated from `ScenarioExplore`, `SimBuilder`, or
    /// `Scenario::replay`.
    #[must_use]
    pub const fn schedule_diverged_expected(&self) -> Option<ScheduleDivergence> {
        match self {
            Self::ScheduleDiverged { expected } => Some(ScheduleDivergence {
                expected: *expected,
            }),
            _ => match self.as_core_error() {
                Some(core_error::CoreError::ScheduleDiverged { expected }) => {
                    Some(ScheduleDivergence {
                        expected: *expected,
                    })
                }
                _ => None,
            },
        }
    }

    /// Returns `Some(index)` when this error represents a choice-oracle divergence condition
    /// regardless of whether it originated from `ScenarioExplore`, `SimBuilder`, or
    /// `Scenario::replay`.
    #[must_use]
    pub const fn choice_diverged_index(&self) -> Option<choice::ChoiceIndex> {
        match self.as_core_error() {
            Some(core_error::CoreError::ChoiceDiverged { index }) => Some(*index),
            _ => None,
        }
    }

    /// Returns `Some(worker)` when this error reports a trace or operation referencing an
    /// unregistered worker regardless of whether it originated from `pgsim-core` or `pgsim-proxy`.
    #[must_use]
    pub const fn unknown_worker_id(&self) -> Option<ids::WorkerId> {
        match self.as_core_error() {
            Some(core_error::CoreError::UnknownWorker(worker)) => Some(*worker),
            _ => None,
        }
    }

    /// Returns `true` if this error represents DPOR sleep-set pruning regardless of whether it
    /// originated from `pgsim-core` or `pgsim-proxy`.
    #[must_use]
    pub const fn is_sleep_set_pruned(&self) -> bool {
        matches!(
            self.as_core_error(),
            Some(core_error::CoreError::SleepSetPruned)
        )
    }

    /// Returns `true` if this error represents an expected deterministic early-stop condition
    /// (`SleepSetPruned`, `ScheduleDiverged`, `ChoiceDiverged`, or `MaxStepsExceeded`).
    #[must_use]
    pub const fn is_early_stop(&self) -> bool {
        self.is_schedule_diverged()
            || matches!(
                self.as_core_error(),
                Some(
                    core_error::CoreError::SleepSetPruned
                        | core_error::CoreError::ChoiceDiverged { .. }
                        | core_error::CoreError::MaxStepsExceeded { .. }
                )
            )
    }

    /// Returns `true` if this error represents a schedule-divergence condition regardless of
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay`.
    #[must_use]
    pub const fn is_schedule_diverged(&self) -> bool {
        self.schedule_diverged_expected().is_some()
    }

    /// Returns `true` if this error represents a choice-oracle divergence condition regardless of
    /// whether it originated from `ScenarioExplore`, `SimBuilder`, or `Scenario::replay`.
    #[must_use]
    pub const fn is_choice_diverged(&self) -> bool {
        self.choice_diverged_index().is_some()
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
