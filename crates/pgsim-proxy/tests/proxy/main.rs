//! Integration test suite for `pgsim-proxy` exercising a real PostgreSQL instance.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod async_races;
mod common;
mod doctor;
mod fault_injection;
mod locks_and_teardown;
mod passthrough_and_cancel;
mod pipelining;
mod rpc;
#[cfg(feature = "tls")]
mod tls;
