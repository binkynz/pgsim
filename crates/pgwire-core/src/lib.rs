//! Sans-IO PostgreSQL v3.0/v3.2 wire-protocol envelope codec and typestate session tracker.
//!
//! This crate is runtime-free and strictly deterministic. It frames messages with zero-copy views,
//! enforces allocation and pipeline bounds via validated types, and tracks server-authoritative
//! transaction status without decoding full `DataRow` values.

#![forbid(unsafe_code)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme {}

pub mod backend;
pub mod cancel;
pub mod command_tag;
pub mod error;
pub mod frame;
pub mod frontend;
pub mod handshake;
pub mod limits;
pub mod session;
pub mod sqlstate;
pub mod version;
pub mod wire;
