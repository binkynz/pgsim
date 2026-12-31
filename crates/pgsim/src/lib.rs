//! Deterministic simulation testing and bounded model checking against real PostgreSQL.
//!
//! This crate is the public Rust facade re-exporting:
//! - [`wire`]: sans-IO PostgreSQL v3.0/v3.2 framing and transaction state types (`pgwire-core`).
//! - [`core`]: deterministic RNG seeds, exploration modes, fault specs, and shrinking (`pgsim-core`).
//! - Curated proxy configuration, doctor report, and outcome types from `pgsim-proxy`.

#![forbid(unsafe_code)]

#[cfg(all(doctest, feature = "tokio-postgres"))]
#[doc = include_str!("../README.md")]
mod readme {}

/// Constructs a compile-time-checked [`std::num::NonZeroUsize`].
///
/// Passing `0` fails to compile.
#[macro_export]
macro_rules! nz {
    ($n:expr) => {{
        const __NZ: ::std::num::NonZeroUsize = match ::std::num::NonZeroUsize::new($n) {
            Some(v) => v,
            None => panic!("nz! requires a non-zero usize"),
        };
        __NZ
    }};
}

pub use pgsim_core::{
    self as core,
    clock::{ClockDelta, ClockPolicy, SimTimestamp, VirtualClockConfig},
    effect::{ExternalFault, ExternalFaultPlan, ExternalStepOutcome, ScheduledExternalFault},
    trace::EffectLabel,
};
#[cfg(feature = "tls")]
pub use pgsim_proxy::tls::{VerifiedClientTls, VerifiedServerTls};
pub use pgsim_proxy::{
    broker::{BrokerOutcome, BrokerStatus, RunArtifacts},
    config::{
        AttributionMode, AutoAssignConfig, DisconnectPolicy, LockObservationMode, PgScheme,
        ProxyConfig, ProxyTimings, UpstreamEndpoint, VIRTUAL_CLOCK_SEARCH_PATH_SQL,
    },
    error::ProxyError,
    pg_control::{DoctorCheck, DoctorReport, DoctorStatus},
    tls::{ClientTls, TlsError, TlsPolicy, UpstreamTls},
};
pub use pgwire_core as wire;

pub use crate::error::{BoxError, BoxResult};

pub mod advanced;
pub mod check;
pub mod config;
mod diagnostics;
pub mod error;
pub mod explore;
pub mod fuzz;
pub mod prelude;
pub mod scenario;
pub mod shrink;
pub mod sim;
pub mod suite;
pub mod sweep;
#[cfg(test)]
mod test_support;
pub mod trace_io;
pub mod worker;
