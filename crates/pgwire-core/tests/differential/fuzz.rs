use bytes::BytesMut;
use pgwire_core::{backend, frame, frontend, handshake, limits, session, version, wire};

#[test]
fn fuzz_arbitrary_bytes_never_panic_and_respect_limits() {
    let lim = limits::FrameLimits::new(
        limits::MaxFrameBytes::new(256).unwrap(),
        limits::MaxPipelineDepth::new(8).unwrap(),
    );

    bolero::check!().with_type::<Vec<u8>>().for_each(|bytes| {
        let mut startup_buf = BytesMut::from(bytes.as_slice());
        let hs = handshake::Handshake::new(lim);

        if let Ok(Some(packet)) = hs.decode(&mut startup_buf) {
            let _ = hs.step(&packet);
        }

        let mut raw_buf = BytesMut::from(bytes.as_slice());
        let startup_msg =
            frame::StartupMessage::new(version::ProtocolVersion::V3_0, Vec::<(&str, &str)>::new());
        let mut startup_stream = BytesMut::from(
            wire::Encode::encode_to_bytes(&startup_msg, lim)
                .unwrap()
                .as_ref(),
        );
        let hs_init = handshake::Handshake::new(lim);
        let init_packet = hs_init.decode(&mut startup_stream).unwrap().unwrap();
        let mut auth = match hs_init.step(&init_packet).unwrap() {
            handshake::HandshakeStep::Authenticate(a) => Some(a),
            _ => None,
        };
        let mut sess: Option<session::Session> = None;

        while let Ok(Some(raw)) = frame::RawFrame::decode(&mut raw_buf, lim) {
            assert!(raw.as_wire_bytes().len() <= lim.max_frame_bytes.get() + 1);

            if let Ok(fe) = frontend::FrontendView::decode(&raw) {
                if let Some(a) = auth.take() {
                    match a.clone().on_frontend(&fe) {
                        Ok(handshake::AuthFrontendStep::Continue(next)) => auth = Some(next),
                        Ok(handshake::AuthFrontendStep::Terminated) | Err(_) => auth = Some(a),
                        _ => auth = Some(a),
                    }
                } else if let Some(ref mut s) = sess {
                    let before_tx = s.tx_status();
                    let mut next = s.clone();

                    if let Ok(session::SessionTransition::Continue(_)) = next.on_frontend(&fe) {
                        assert_eq!(next.tx_status(), before_tx);
                        assert!(next.pending_ready_for_queries() <= lim.max_pipeline_depth.get());

                        if let session::Exchange::Extended(p) = next.exchange() {
                            assert!(p.depth() <= lim.max_pipeline_depth.get());
                            assert!(p.in_flight_syncs() <= lim.max_pipeline_depth.get());
                        }

                        *s = next;
                    }
                }
            }

            if let Ok(be) = backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0) {
                if let Some(a) = auth.take() {
                    match a.clone().on_backend(&be) {
                        Ok(handshake::AuthStep::Continue(next)) => auth = Some(next),
                        Ok(handshake::AuthStep::Ready(s)) => sess = Some(s),
                        _ => auth = Some(a),
                    }
                } else if let Some(ref mut s) = sess {
                    let before_tx = s.tx_status();
                    let mut next = s.clone();

                    if let Ok(session::SessionTransition::Continue(_)) = next.on_backend(&be) {
                        if !matches!(be, backend::BackendView::ReadyForQuery { .. }) {
                            assert_eq!(next.tx_status(), before_tx);
                        }

                        *s = next;
                    }
                }
            }

            let _ = backend::BackendView::decode(&raw, version::ProtocolVersion::V3_2);
        }
    });
}
