//! Curated prelude re-exporting everyday `pgsim` types for simulation tests.

pub use pgsim_core::{
    fault::{
        FaultKind, FaultPolicy, FaultRule, IsolationLevel, RuleFaultInjector, SiteKind,
        SweepFilter, TxControlFilter,
    },
    ids::{Seed, WorkerId},
    trace::CheckpointLabel,
};
pub use pgsim_proxy::config::{LockObservationMode, UpstreamEndpoint};

pub use crate::{
    check::{CheckContext, IntoInvariant, WorkerErrorHandling},
    config::SimConfig,
    error::{BoxError, BoxResult},
    explore::{BoundedExhaustiveOutcome, DivergencePolicy},
    fuzz::CoverageGuidedOutcome,
    scenario::Scenario,
    sim::{SimBuilder, SimOutcome, WorkerResult},
    sweep::{InvariantStatus, SweepOutcome},
    worker::WorkerHandle,
};
