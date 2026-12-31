//! Curated prelude re-exporting everyday `pgsim` types for simulation tests.

pub use pgsim_core::{
    choice::ChoiceBounds,
    clock::{ClockDelta, ClockPolicy, SimTimestamp, VirtualClockConfig},
    effect::{ExternalFault, ExternalFaultPlan, ExternalStepOutcome, ScheduledExternalFault},
    fault::{
        FaultKind, FaultPolicy, FaultRule, FaultSet, IsolationLevel, SiteFilter, SiteKind,
        SweepLimit,
    },
    ids::{Seed, WorkerId},
    policy::{coverage::FuzzFaults, pct::PctOptions},
    trace::{EffectLabel, Trace},
};
#[cfg(feature = "tls")]
pub use pgsim_proxy::tls::{VerifiedClientTls, VerifiedServerTls};
pub use pgsim_proxy::{
    config::{
        AttributionMode, AutoAssignConfig, DisconnectPolicy, ProxyTimings,
        VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    },
    tls::{ClientTls, TlsPolicy, UpstreamTls},
};

pub use crate::{
    check::{CheckContext, CheckError, CheckResult, WorkerErrors},
    error::SimError,
    explore::{ExploreDivergence, ExploreOutcome},
    fuzz::FuzzOutcome,
    nz,
    scenario::{ReplayDivergence, Scenario, SuiteStopPolicy},
    shrink::{ReproductionStatus, ShrinkOutcome},
    suite::{
        NonEmpty, RuntimeFailureKind, SuiteOutcome, TraceEntryMeta, TraceEntryName, TraceFailure,
        TraceFailureKind, TraceSuite, TraceSuiteEntry,
    },
    sweep::SweepOutcome,
    worker::WorkerHandle,
};
