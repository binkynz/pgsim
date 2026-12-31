//! Tokio I/O shell driving `pgwire-core` and `pgsim-core` against a real PostgreSQL instance.
//!
//! Responsibilities include client/backend socket forwarding, continuous backend reads for
//! asynchronous `NotificationResponse` delivery, `pg_blocking_pids()` observation, `SO_LINGER(0)`
//! TCP RST emission, and synchronous `pg_terminate_backend` teardown on disconnects.

#![forbid(unsafe_code)]

#[cfg(doctest)]
#[doc = include_str!("../README.md")]
mod readme {}

pub mod broker;
pub mod config;
pub(crate) mod connection;
pub mod error;
pub(crate) mod listener;
pub mod pg_control;
pub mod rpc;
pub mod runtime;
pub mod tls;
pub mod transport;

#[cfg(test)]
mod test_support;
