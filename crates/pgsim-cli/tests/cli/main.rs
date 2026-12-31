//! Integration test suite for the `pgsim` CLI binary.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[allow(dead_code)]
#[path = "../../src"]
mod cli_src {
    pub(crate) mod output;
}
use cli_src::output;

mod diff;
mod doctor;
mod explore_and_fuzz;
mod inspect;
mod process_support;
mod proxy_and_replay;
mod schema;
mod sweep_and_shrink;
mod verify;
