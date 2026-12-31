//! Integration test suite for the public `pgsim` Rust SDK.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod archetypes;
mod attribution;
mod clock;
mod coverage;
mod explore;
mod external_effects;
mod protocol_stress;
mod scenario;
mod scenarios;
mod simulation;
mod sqlx_driver;
mod suite;
mod wait_helpers;
