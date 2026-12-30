//! Curated prelude re-exporting everyday `pgsim` types for simulation tests.

pub use pgsim_core::{
    fault::{
        FaultKind, FaultPolicy, FaultRule, IsolationLevel, RuleFaultInjector, SamplingStrategy,
        SiteKind, SweepFilter, TxControlFilter,
    },
    ids::{Seed, WorkerId},
    shrink::ShrinkReport,
    trace::{CheckpointLabel, SqlFingerprint, Trace},
};
pub use pgsim_proxy::config::{LockObservationMode, UpstreamEndpoint};

pub use crate::{
    check::{CheckContext, CheckResult, IntoInvariant, WorkerErrorHandling},
    config::SimConfig,
    error::{BoxError, BoxResult, SimError},
    explore::{BoundedExhaustiveOutcome, DivergencePolicy},
    fuzz::CoverageGuidedOutcome,
    scenario::{
        Scenario, ScenarioExploreOutcome, ScenarioFuzzOutcome, ScenarioShrinkOutcome,
        ScenarioSweepOutcome,
    },
    sim::{SimBuilder, SimOutcome, WorkerResult},
    sweep::{InvariantStatus, SweepOutcome},
    worker::WorkerHandle,
};
