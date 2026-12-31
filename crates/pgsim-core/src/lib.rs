//! Sans-IO deterministic scheduler, fault injection, cycle detection, trace codec, and shrinking.
//!
//! All state transitions are driven by explicit [`ids::Seed`] values and ordered collections
//! (`BTreeMap` / `BTreeSet`), guaranteeing reproducible execution across hosts and runs.

#![forbid(unsafe_code)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme {}

pub mod choice;
pub mod clock;
pub mod coordinator;
pub mod effect;
pub mod error;
pub mod fault;
pub mod ids;
pub mod lock_graph;
pub mod observer;
pub mod policy;
pub mod shrink;
pub mod trace;
