//! TCP proxy listener spawning per-connection protocol drivers wired to a [`broker::BrokerHandle`].

use std::{fmt, net::SocketAddr};

use tokio::{net::TcpListener, task::JoinSet, time::timeout};

use crate::{broker, config, connection, error};

/// Bound TCP proxy listener that spawns per-connection drivers wired to a [`broker::BrokerHandle`].
pub struct ProxyServer {
    listener: TcpListener,
    local_addr: SocketAddr,
    config: config::ProxyConfig,
    upstream_addr: SocketAddr,
    broker: broker::BrokerHandle,
}

impl fmt::Debug for ProxyServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ProxyServer")
            .field("local_addr", &self.local_addr)
            .field("upstream_addr", &self.upstream_addr)
            .field("broker", &self.broker)
            .finish()
    }
}

impl ProxyServer {
    /// Binds a TCP proxy listener using `config.listen_addr`.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::InvalidUpstreamUrl`] or [`error::ProxyError::Io`].
    pub async fn bind(
        config: config::ProxyConfig,
        broker: broker::BrokerHandle,
    ) -> Result<Self, error::ProxyError> {
        let upstream_addr = config.upstream.resolve_tcp_addr().await?;
        let listener = TcpListener::bind(config.listen_addr).await?;
        let local_addr = listener.local_addr()?;

        Ok(Self {
            listener,
            local_addr,
            config,
            upstream_addr,
            broker,
        })
    }

    /// Returns the actual bound local socket address (useful when binding port `0`).
    #[must_use]
    pub const fn local_addr(&self) -> SocketAddr {
        self.local_addr
    }

    /// Accepts and drives client connections until the broker broadcasts shutdown, then allows
    /// in-flight connections a bounded grace period to complete teardown barriers.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] if accepting fails, or a fatal teardown error reported
    /// by a managed connection.
    pub async fn serve(self) -> Result<(), error::ProxyError> {
        let mut shutdown_rx = self.broker.subscribe_shutdown();
        let mut connections = JoinSet::new();
        let mut fatal_error: Option<error::ProxyError> = None;

        loop {
            tokio::select! {
                changed = shutdown_rx.changed() => {
                    if changed.is_err() || *shutdown_rx.borrow() == broker::ShutdownSignal::Stopping {
                        break;
                    }
                }
                Some(joined) = connections.join_next(), if !connections.is_empty() => {
                    Self::record_conn_outcome(joined, &mut fatal_error, &self.broker);
                }
                accepted = self.listener.accept() => {
                    let (stream, _peer) = accepted?;
                    let cfg = self.config.clone();
                    let upstream_addr = self.upstream_addr;
                    let broker = self.broker.clone();

                    connections.spawn(async move {
                        let driver = connection::ConnectionDriver::new(cfg, upstream_addr, broker);
                        driver.handle(stream).await
                    });
                }
            }
        }

        let grace_period = self.config.timings.teardown_timeout;
        let drained = timeout(grace_period, async {
            while let Some(joined) = connections.join_next().await {
                Self::record_conn_outcome(joined, &mut fatal_error, &self.broker);
            }
        })
        .await;

        if drained.is_err() {
            tracing::warn!(
                ?grace_period,
                "proxy shutdown grace period expired; aborting remaining connections"
            );
            connections.abort_all();
            while let Some(joined) = connections.join_next().await {
                Self::record_conn_outcome(joined, &mut fatal_error, &self.broker);
            }
        }

        if let Some(err) = fatal_error {
            return Err(err);
        }

        Ok(())
    }

    fn record_conn_outcome(
        joined: Result<Result<(), error::ProxyError>, tokio::task::JoinError>,
        fatal_error: &mut Option<error::ProxyError>,
        broker: &broker::BrokerHandle,
    ) {
        match joined {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                let is_fatal = err.is_fatal_teardown();
                if is_fatal {
                    tracing::error!(%err, "fatal teardown error on proxied connection");
                    if fatal_error.is_none() {
                        *fatal_error = Some(err);
                        broker.signal_shutdown();
                    }
                } else {
                    tracing::debug!(%err, "proxied connection exited with error");
                }
            }
            Err(join_err) if !join_err.is_cancelled() => {
                tracing::error!(%join_err, "proxied connection task panicked");
                if fatal_error.is_none() {
                    *fatal_error = Some(error::ProxyError::TaskJoin(join_err));
                    broker.signal_shutdown();
                }
            }
            Err(_) => {}
        }
    }
}
