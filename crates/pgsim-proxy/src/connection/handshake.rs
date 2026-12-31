//! Startup handshake, SSL/GSS negotiation decline, out-of-band `CancelRequest` forwarding,
//! unmanaged bidirectional pass-through, and authenticated `Session` establishment.

use std::net::SocketAddr;

use pgsim_core::ids;
use pgwire_core::{backend, error as wire_error, frame, frontend, handshake, session};
use tokio::{io::copy_bidirectional, net::TcpStream, sync::watch};

use crate::{broker, config, connection, error, transport};

/// Authenticated connection attribution determined during startup handshake.
pub(super) enum AuthenticatedBinding {
    /// Explicitly bound to `worker` via startup `application_name=pgsim:<id>`.
    Bound(ids::WorkerId),
    /// Attached unbound in [`config::AttributionMode::DynamicSession`] mode.
    Unbound,
    /// Pending deterministic worker ID minting in [`config::AttributionMode::AutoAssign`] mode.
    AutoAssign,
}

/// Split client/backend socket halves and established protocol session returned after auth.
pub(super) struct AuthenticatedConnection {
    pub(super) binding: AuthenticatedBinding,
    pub(super) sockets: connection::ProxySockets,
    pub(super) session: session::Session,
}

/// Terminal outcome of [`HandshakeHandler::run`].
pub(super) enum HandshakeOutcome {
    /// Connection closed or finished auth without entering steady state.
    Done,
    /// Managed worker connection authenticated and ready for scheduled proxying.
    Authenticated(Box<AuthenticatedConnection>),
}

/// Performs startup negotiation and dispatches cancel requests, pass-throughs, or managed auth.
pub(super) struct HandshakeHandler {
    config: config::ProxyConfig,
    upstream_addr: SocketAddr,
    shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
}

impl HandshakeHandler {
    pub(super) const fn new(
        config: config::ProxyConfig,
        upstream_addr: SocketAddr,
        shutdown_rx: watch::Receiver<broker::ShutdownSignal>,
    ) -> Self {
        Self {
            config,
            upstream_addr,
            shutdown_rx,
        }
    }

    fn is_stopping(&self) -> bool {
        *self.shutdown_rx.borrow() == broker::ShutdownSignal::Stopping
    }

    async fn wait_shutdown(rx: &mut watch::Receiver<broker::ShutdownSignal>) {
        loop {
            if *rx.borrow() == broker::ShutdownSignal::Stopping {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    pub(super) async fn run(
        mut self,
        client_tcp: TcpStream,
    ) -> Result<HandshakeOutcome, error::ProxyError> {
        if self.is_stopping() {
            return Ok(HandshakeOutcome::Done);
        }

        let mut client = transport::FramedStream::new(client_tcp, self.config.frame_limits);

        let Some((startup_packet, authenticating)) = self.negotiate_startup(&mut client).await?
        else {
            return Ok(HandshakeOutcome::Done);
        };

        let app_name = authenticating.application_name();

        // Out-of-band control connections always pass through unmanaged in every attribution mode.
        if app_name == Some(config::CONTROL_APPLICATION_NAME) {
            self.run_passthrough(client, &startup_packet).await?;
            return Ok(HandshakeOutcome::Done);
        }

        let explicit_worker = app_name.and_then(ids::WorkerId::parse_application_name);
        let binding = match (explicit_worker, self.config.attribution) {
            (Some(worker), _) => AuthenticatedBinding::Bound(worker),
            (None, config::AttributionMode::Explicit) => {
                self.run_passthrough(client, &startup_packet).await?;
                return Ok(HandshakeOutcome::Done);
            }
            (None, config::AttributionMode::DynamicSession) => AuthenticatedBinding::Unbound,
            (None, config::AttributionMode::AutoAssign(_)) => AuthenticatedBinding::AutoAssign,
        };

        self.authenticate(binding, client, &startup_packet, authenticating)
            .await
    }

    async fn negotiate_startup(
        &mut self,
        client: &mut transport::FramedStream,
    ) -> Result<Option<(frame::StartupPacket, handshake::Authenticating)>, error::ProxyError> {
        let mut hs = handshake::Handshake::new(self.config.frame_limits);

        loop {
            let next_packet = tokio::select! {
                biased;
                () = Self::wait_shutdown(&mut self.shutdown_rx) => return Ok(None),
                pkt = client.read_startup() => pkt?,
            };
            let Some(packet) = next_packet else {
                return Ok(None);
            };

            match hs.step(&packet)? {
                handshake::HandshakeStep::OutOfBandCancel(_cancel) => {
                    self.forward_cancel_request(&packet).await?;
                    return Ok(None);
                }
                handshake::HandshakeStep::DeclineNegotiation { next, .. } => {
                    client.write_ssl_decline().await?;
                    hs = next;
                }
                handshake::HandshakeStep::Authenticate(auth) => {
                    return Ok(Some((packet, auth)));
                }
                _ => {
                    return Err(error::ProxyError::Wire(
                        wire_error::WireError::InvalidProtocolState {
                            phase: "Handshake",
                            event: "StartupPacket",
                        },
                    ));
                }
            }
        }
    }

    async fn forward_cancel_request(
        &self,
        packet: &frame::StartupPacket,
    ) -> Result<(), error::ProxyError> {
        let mut backend = transport::FramedStream::new(
            TcpStream::connect(self.upstream_addr).await?,
            self.config.frame_limits,
        );

        backend.write_bytes(packet.as_wire_bytes()).await?;

        Ok(())
    }

    async fn run_passthrough(
        &mut self,
        client: transport::FramedStream,
        startup_packet: &frame::StartupPacket,
    ) -> Result<(), error::ProxyError> {
        let connect_res = tokio::select! {
            biased;
            () = Self::wait_shutdown(&mut self.shutdown_rx) => return Ok(()),
            res = TcpStream::connect(self.upstream_addr) => res,
        };
        let mut backend_tcp = connect_res?;
        let _ = backend_tcp.set_nodelay(true);

        let (mut client_tcp, leftover) = client.into_parts();
        tokio::io::AsyncWriteExt::write_all(&mut backend_tcp, startup_packet.as_wire_bytes())
            .await?;

        if !leftover.is_empty() {
            tokio::io::AsyncWriteExt::write_all(&mut backend_tcp, &leftover).await?;
        }

        tokio::io::AsyncWriteExt::flush(&mut backend_tcp).await?;
        tokio::select! {
            biased;
            () = Self::wait_shutdown(&mut self.shutdown_rx) => {}
            res = copy_bidirectional(&mut client_tcp, &mut backend_tcp) => {
                let _ = res?;
            }
        }

        Ok(())
    }

    async fn authenticate(
        &mut self,
        binding: AuthenticatedBinding,
        client: transport::FramedStream,
        startup_packet: &frame::StartupPacket,
        mut authenticating: handshake::Authenticating,
    ) -> Result<HandshakeOutcome, error::ProxyError> {
        let connect_res = tokio::select! {
            biased;
            () = Self::wait_shutdown(&mut self.shutdown_rx) => return Ok(HandshakeOutcome::Done),
            res = TcpStream::connect(self.upstream_addr) => res,
        };
        let mut backend = transport::FramedStream::new(connect_res?, self.config.frame_limits);

        backend.write_bytes(startup_packet.as_wire_bytes()).await?;

        let mut client_halves = connection::FramedHalves::from_stream(client);
        let mut backend_halves = connection::FramedHalves::from_stream(backend);

        let active_session = loop {
            tokio::select! {
                biased;
                () = Self::wait_shutdown(&mut self.shutdown_rx) => {
                    return Ok(HandshakeOutcome::Done);
                }
                be = backend_halves.reader.read_frame() => {
                    let Some(frame) = be? else {
                        return Ok(HandshakeOutcome::Done);
                    };

                    let version = authenticating.protocol_version();
                    let view = backend::BackendView::decode(&frame, version)?;
                    let step = authenticating.on_backend(&view)?;
                    client_halves.writer.write_frame(&frame).await?;

                    match step {
                        handshake::AuthStep::Continue(next) => authenticating = next,
                        handshake::AuthStep::Ready(session) => break session,
                        handshake::AuthStep::Failed { .. } => return Ok(HandshakeOutcome::Done),
                        _ => {
                            return Err(error::ProxyError::Wire(
                                wire_error::WireError::InvalidProtocolState {
                                    phase: "Authenticating",
                                    event: "BackendMessage",
                                },
                            ));
                        }
                    }
                }
                fe = client_halves.reader.read_frame() => {
                    let Some(frame) = fe? else {
                        return Ok(HandshakeOutcome::Done);
                    };

                    let view = frontend::FrontendView::decode(&frame)?;
                    let step = authenticating.on_frontend(&view)?;
                    backend_halves.writer.write_frame(&frame).await?;

                    match step {
                        handshake::AuthFrontendStep::Continue(next) => authenticating = next,
                        handshake::AuthFrontendStep::Terminated => {
                            return Ok(HandshakeOutcome::Done);
                        }
                        _ => {
                            return Err(error::ProxyError::Wire(
                                wire_error::WireError::InvalidProtocolState {
                                    phase: "Authenticating",
                                    event: "FrontendMessage",
                                },
                            ));
                        }
                    }
                }
            }
        };

        Ok(HandshakeOutcome::Authenticated(Box::new(
            AuthenticatedConnection {
                binding,
                sockets: connection::ProxySockets {
                    client: client_halves,
                    backend: backend_halves,
                },
                session: active_session,
            },
        )))
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use tokio::net::TcpListener;

    use super::*;

    #[tokio::test]
    async fn negotiate_startup_exits_promptly_on_shutdown() {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let _client = TcpStream::connect(addr).await.unwrap();
        let (server_stream, _) = listener.accept().await.unwrap();

        let upstream =
            config::UpstreamEndpoint::parse("postgres://postgres@127.0.0.1:5432/postgres").unwrap();
        let proxy_cfg = config::ProxyConfig::new(addr, upstream);
        let (shutdown_tx, shutdown_rx) = watch::channel(broker::ShutdownSignal::Running);
        let handler = HandshakeHandler::new(proxy_cfg, addr, shutdown_rx);

        let task = tokio::spawn(handler.run(server_stream));
        tokio::time::sleep(Duration::from_millis(10)).await;
        shutdown_tx.send(broker::ShutdownSignal::Stopping).unwrap();

        let res = tokio::time::timeout(Duration::from_millis(200), task)
            .await
            .expect("handshake handler did not exit on shutdown")
            .unwrap()
            .unwrap();
        assert!(matches!(res, HandshakeOutcome::Done));
    }
}
