//! Per-connection PostgreSQL wire driver using `pgwire-core` typestate machines.
//!
//! Handles `SSLRequest`/`GSSENCRequest` decline, out-of-band `CancelRequest` forwarding,
//! unscheduled pass-through for unmanaged connections, continuous backend reads for asynchronous
//! `NotificationResponse` delivery, server-authoritative SQLSTATE fault injection, `COPY`,
//! `SO_LINGER(0)` TCP RST emission on ambiguous commits, lock-wait observation, and synchronous
//! teardown on disconnects.

use std::{net::SocketAddr, time::Duration};

use pgsim_core::ids;
use tokio::{net::TcpStream, sync::watch};

use crate::{broker, config, error, transport};

mod faults;
mod handshake;
mod isolation;
#[cfg(test)]
pub(crate) mod pipeline;
#[cfg(not(test))]
mod pipeline;
mod session;
mod sql_scan;

/// Paired framed reader and writer halves for one side of a proxied TCP connection.
pub(super) struct FramedHalves {
    pub(super) reader: transport::FramedReader,
    pub(super) writer: transport::FramedWriter,
}

impl FramedHalves {
    pub(super) fn from_stream(stream: transport::FramedStream) -> Self {
        let (reader, writer) = stream.into_split();

        Self { reader, writer }
    }

    pub(super) fn reunite(self) -> Result<transport::FramedStream, error::ProxyError> {
        transport::FramedStream::reunite(self.reader, self.writer)
    }

    pub(super) fn abort_with_rst(self) -> Result<(), error::ProxyError> {
        self.reunite()?.abort_with_rst()?;

        Ok(())
    }
}

/// Client and backend framed socket halves owned by a single proxied connection.
pub(super) struct ProxySockets {
    pub(super) client: FramedHalves,
    pub(super) backend: FramedHalves,
}

/// Broker-assigned identity for a managed worker connection.
///
/// Backend PID is owned exclusively by [`pipeline::ConnectionPipeline`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct PeerIdentity {
    pub(super) conn: ids::ConnectionId,
    pub(super) worker: ids::WorkerId,
}

/// Shared broker handle and shutdown subscription for one managed connection.
pub(super) struct SessionControl {
    pub(super) broker: broker::BrokerHandle,
    pub(super) shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
}

impl SessionControl {
    pub(super) fn new(broker: broker::BrokerHandle) -> Self {
        let shutdown_rx = broker.subscribe_shutdown();

        Self {
            broker,
            shutdown_rx,
        }
    }

    pub(super) fn is_stopping(&self) -> bool {
        *self.shutdown_rx.borrow() == broker::ShutdownSignal::Stopping
    }

    /// Waits until shutdown is signalled or the shutdown watch sender closes.
    pub(super) async fn wait_shutdown(&mut self) {
        loop {
            if self.is_stopping() {
                return;
            }

            if self.shutdown_rx.changed().await.is_err() {
                return;
            }
        }
    }
}

/// Lock-wait probe timings derived from [`config::ProxyConfig`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct WaitPollTimings {
    pub(super) observation_delay: Duration,
    pub(super) poll_interval: Duration,
}

impl WaitPollTimings {
    pub(super) const fn from_config(cfg: &config::ProxyConfig) -> Self {
        Self {
            observation_delay: cfg.timings.wait_observation_delay,
            poll_interval: cfg.timings.lock_poll_interval,
        }
    }
}

/// Per-connection proxy driver parameterized by proxy config, resolved upstream address, and
/// broker handle.
pub struct ConnectionDriver {
    config: config::ProxyConfig,
    upstream_addr: SocketAddr,
    broker: broker::BrokerHandle,
}

impl ConnectionDriver {
    /// Creates a new [`ConnectionDriver`].
    #[must_use]
    pub const fn new(
        config: config::ProxyConfig,
        upstream_addr: SocketAddr,
        broker: broker::BrokerHandle,
    ) -> Self {
        Self {
            config,
            upstream_addr,
            broker,
        }
    }

    /// Drives one accepted client TCP socket through handshake, authentication, and proxying.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError`] on framing, protocol, socket, or control teardown errors.
    pub async fn handle(self, client_tcp: TcpStream) -> Result<(), error::ProxyError> {
        let shutdown_rx = self.broker.subscribe_shutdown();
        let handler =
            handshake::HandshakeHandler::new(self.config.clone(), self.upstream_addr, shutdown_rx);
        let outcome = handler.run(client_tcp).await?;

        let handshake::HandshakeOutcome::Authenticated(parts) = outcome else {
            return Ok(());
        };

        let managed = session::ManagedConnection::start(&self.config, self.broker, *parts).await?;
        managed.run().await
    }
}
