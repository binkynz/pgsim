//! Integration test suite for the public `pgsim` Rust SDK.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod archetypes;
mod coverage;
mod explore;
mod scenario;
mod scenarios;
mod simulation;
mod sqlx_driver;
mod wait_helpers;
