//! Differential fuzzing and property tests for `pgwire-core` against `postgres-protocol`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod backend;
mod common;
mod frontend;
mod fuzz;
