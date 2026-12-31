//! Low-level runners and builders for advanced custom harnesses.

pub use pgsim_core::fault::RuleFaultInjector;

pub use crate::{
    check::IntoInvariant,
    explore::{
        BoundedExhaustiveConfig, BoundedExhaustiveRunner, DporRunOutcome, ExploreDivergence,
        ExploreError, ExploreOutcome, RunPlan,
    },
    fuzz::{CoverageGuidedRunner, CoverageRunPlan, FuzzOutcome, FuzzRunOutcome},
    shrink::run as shrink_run,
    sim::{SimBuilder, SimRunOutput, SimRunState, WorkerResult},
    sweep::{InvariantStatus, SweepOutcome, SweepRunner},
};
