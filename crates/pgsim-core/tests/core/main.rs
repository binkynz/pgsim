//! Integration test suite covering `pgsim-core` modules.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod bolero_props;
mod choice;
mod common;
mod coordinator;
mod coverage;
mod dpor;
mod dpor_oracle;
mod fault;
mod ids;
mod lock_graph;
mod policy;
mod shrink;
mod trace;
