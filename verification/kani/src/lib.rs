//! Kani bounded model-checking harnesses verifying `pgwire-core` and `pgsim-core` invariants.
//!
//! Run with `cargo kani --manifest-path verification/kani/Cargo.toml` when `cargo-kani` is
//! installed. Plain `#[cfg(test)]` smoke drivers reuse the same invariant checks so
//! `cargo clippy` and `cargo test` keep the harness code compiling on every PR.

#![forbid(unsafe_code)]

#[cfg(any(kani, test))]
mod pgsim;
#[cfg(any(kani, test))]
mod pgwire;
