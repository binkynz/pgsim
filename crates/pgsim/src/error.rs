//! Top-level error types for `pgsim` simulation and shrinking runs.

use pgsim_core::{error as core_error, ids};
use thiserror::Error;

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
    /// Local trace file I/O failed.
    #[error(transparent)]
    Io(#[from] std::io::Error),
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
