//! Kani bounded model-checking harnesses verifying `pgwire-core` and `pgsim-core` invariants.
//!
//! Run with `cargo kani --manifest-path verification/kani/Cargo.toml` when `cargo-kani` is
//! installed.

#![forbid(unsafe_code)]

#[cfg(kani)]
mod pgsim;
#[cfg(kani)]
mod pgwire;
