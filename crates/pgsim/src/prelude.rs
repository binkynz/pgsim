//! Curated prelude re-exporting everyday `pgsim` types for simulation tests.

pub use pgsim_core::{
    fault::{FaultKind, FaultPolicy, FaultRule, IsolationLevel, RuleFaultInjector, SiteKind},
    ids::{Seed, WorkerId},
    trace::CheckpointLabel,
};
pub use pgsim_proxy::config::{LockObservationMode, UpstreamEndpoint};

pub use crate::{
    config::SimConfig,
    scenario::Scenario,
    sim::{SimBuilder, SimOutcome, WorkerResult},
    sweep::InvariantStatus,
    worker::WorkerHandle,
};
