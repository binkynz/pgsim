//! Golden wire-packet and typestate session tests for `pgwire-core`.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod command_tag;
mod common;
mod copy;
mod errors;
mod framing;
mod handshake;
mod session;
