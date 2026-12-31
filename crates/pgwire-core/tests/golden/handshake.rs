use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};
use pgwire_core::{backend, cancel, error, frame, frontend, handshake, limits, version, wire};

use crate::common;

#[test]
fn startup_v3_0_and_v3_2_round_trip() {
    let lim = limits::FrameLimits::default();

    for ver in [
        version::ProtocolVersion::V3_0,
        version::ProtocolVersion::V3_2,
    ] {
        let mut expected = BTreeMap::new();
        expected.insert("user".to_owned(), "postgres".to_owned());
        expected.insert("database".to_owned(), "pgsim".to_owned());
        expected.insert("application_name".to_owned(), "sim-test".to_owned());

        let original = frame::StartupMessage::new(ver, expected.clone());
        let wire_bytes = wire::Encode::encode_to_bytes(&original, lim).unwrap();

        let mut stream = BytesMut::new();
        let mut decoded = None;

        for &b in wire_bytes.as_ref() {
            stream.put_u8(b);

            if let Some(p) = frame::StartupPacket::decode(&mut stream, lim).unwrap() {
                decoded = Some(p);
            }
        }

        assert!(stream.is_empty());

        let packet = decoded.unwrap();
        assert_eq!(packet.as_wire_bytes(), wire_bytes.as_ref());

        match packet.as_view() {
            frame::StartupView::Startup {
                protocol_code,
                version: decoded_ver,
                params,
            } => {
                assert_eq!(protocol_code, ver.code());
                assert_eq!(decoded_ver, ver);
                assert_eq!(params.user(), Some("postgres"));
                assert_eq!(params.database(), Some("pgsim"));
                assert_eq!(params.application_name(), Some("sim-test"));
                assert_eq!(params.to_btree_map(), expected);
            }
            other => panic!("expected Startup view, got {other:?}"),
        }
    }
}

#[test]
fn direct_tls_client_hello_rejected_immediately() {
    let lim = limits::FrameLimits::default();

    let mut single = BytesMut::from(&[frame::DIRECT_TLS_CLIENT_HELLO_BYTE][..]);
    assert_eq!(
        frame::StartupPacket::decode(&mut single, lim),
        Err(error::WireError::DirectTlsUnsupported)
    );

    let mut hello = BytesMut::from(&[0x16, 0x03, 0x01, 0x00, 0x20][..]);
    assert_eq!(
        frame::StartupPacket::decode(&mut hello, lim),
        Err(error::WireError::DirectTlsUnsupported)
    );
}

#[test]
fn startup_short_header_4_to_7_rejected_immediately() {
    let lim = limits::FrameLimits::default();

    for len in 4u32..8 {
        let mut src = BytesMut::from(&len.to_be_bytes()[..]);
        assert_eq!(
            frame::StartupPacket::decode(&mut src, lim),
            Err(error::WireError::InvalidStartupFrame {
                code: 0,
                length: usize::try_from(len).unwrap(),
            })
        );
    }
}

#[test]
fn ssl_and_gss_requests_and_out_of_band_cancel() {
    let lim = limits::FrameLimits::default();
    let mut hs = handshake::Handshake::new(lim);

    for (req_bytes, expected_view) in [
        (
            wire::Encode::encode_to_bytes(&frame::SslRequest, lim).unwrap(),
            frame::StartupView::SslRequest,
        ),
        (
            wire::Encode::encode_to_bytes(&frame::GssEncRequest, lim).unwrap(),
            frame::StartupView::GssEncRequest,
        ),
    ] {
        let mut buf = BytesMut::from(req_bytes.as_ref());
        let packet = hs.decode(&mut buf).unwrap().unwrap();
        assert_eq!(packet.as_view(), expected_view);

        match hs.step(&packet).unwrap() {
            handshake::HandshakeStep::DeclineNegotiation { response, next } => {
                assert_eq!(response, frame::SslResponse::Decline);
                assert_eq!(response.to_byte(), b'N');
                assert_eq!(
                    wire::Encode::encode_to_bytes(&response, lim)
                        .unwrap()
                        .as_ref(),
                    b"N"
                );
                hs = next;
            }
            other => panic!("unexpected step: {other:?}"),
        }
    }

    let secret = cancel::CancelKey::from_request(Bytes::from(vec![0xab; 32])).unwrap();
    let req = cancel::CancelRequest {
        pid: cancel::BackendPid(4242),
        secret,
    };
    let mut buf = BytesMut::from(wire::Encode::encode_to_bytes(&req, lim).unwrap().as_ref());
    let packet = hs.decode(&mut buf).unwrap().unwrap();

    match hs.step(&packet).unwrap() {
        handshake::HandshakeStep::OutOfBandCancel(decoded) => assert_eq!(decoded, req),
        other => panic!("expected OutOfBandCancel, got {other:?}"),
    }
}

#[test]
fn cancel_key_validation_for_v3_0_and_v3_2() {
    let v30 = version::ProtocolVersion::V3_0;
    let v32 = version::ProtocolVersion::V3_2;

    assert!(cancel::CancelKey::for_version(v30, Bytes::from_static(&[1, 2, 3, 4])).is_ok());
    assert_eq!(
        cancel::CancelKey::for_version(v30, Bytes::from_static(&[1, 2, 3])),
        Err(error::WireError::InvalidCancelKeyLength {
            len: 3,
            version: v30,
        })
    );
    assert_eq!(
        cancel::CancelKey::for_version(v30, Bytes::from(vec![1; 5])),
        Err(error::WireError::InvalidCancelKeyLength {
            len: 5,
            version: v30,
        })
    );

    assert!(cancel::CancelKey::for_version(v32, Bytes::from(vec![9; 4])).is_ok());
    assert!(cancel::CancelKey::for_version(v32, Bytes::from(vec![9; 32])).is_ok());
    assert!(cancel::CancelKey::for_version(v32, Bytes::from(vec![9; 256])).is_ok());
    assert_eq!(
        cancel::CancelKey::for_version(v32, Bytes::from(vec![9; 3])),
        Err(error::WireError::InvalidCancelKeyLength {
            len: 3,
            version: v32,
        })
    );
    assert_eq!(
        cancel::CancelKey::for_version(v32, Bytes::from(vec![9; 257])),
        Err(error::WireError::InvalidCancelKeyLength {
            len: 257,
            version: v32,
        })
    );
}

#[test]
fn negotiate_protocol_version_downgrades_before_backend_key_data() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let auth = common::TestSession::authenticate(
        lim,
        version::ProtocolVersion::V3_2,
        &[("application_name", "neg-test")],
    );
    assert_eq!(auth.protocol_version(), version::ProtocolVersion::V3_2);
    assert_eq!(auth.application_name(), Some("neg-test"));

    let neg_raw = fb.negotiate(0, &["custom_opt"]);
    let neg_view = backend::BackendView::decode(&neg_raw, auth.protocol_version()).unwrap();

    match &neg_view {
        backend::BackendView::NegotiateProtocolVersion {
            newest_minor_version,
            unrecognized_options,
        } => {
            assert_eq!(*newest_minor_version, 0);
            let opts: Vec<&str> = unrecognized_options.iter().collect();
            assert_eq!(opts, vec!["custom_opt"]);
            assert_eq!(unrecognized_options.len(), 1);
            assert!(!unrecognized_options.is_empty());
        }
        other => panic!("expected NegotiateProtocolVersion, got {other:?}"),
    }

    let auth = match auth.on_backend(&neg_view).unwrap() {
        handshake::AuthStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(auth.protocol_version(), version::ProtocolVersion::V3_0);

    // 32-byte key must now be rejected under downgraded v3.0.
    let raw_key32 = fb.backend_key_data(cancel::BackendPid(100), &[7u8; 32]);
    assert_eq!(
        backend::BackendView::decode(&raw_key32, auth.protocol_version()),
        Err(error::WireError::InvalidCancelKeyLength {
            len: 32,
            version: version::ProtocolVersion::V3_0,
        })
    );

    // 4-byte key succeeds under v3.0.
    let raw_key4 = fb.backend_key_data(cancel::BackendPid(100), &[7u8; 4]);
    let key_view = backend::BackendView::decode(&raw_key4, auth.protocol_version()).unwrap();
    let auth = match auth.on_backend(&key_view).unwrap() {
        handshake::AuthStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(auth.backend_key().unwrap().pid, cancel::BackendPid(100));
}

#[test]
fn future_v3_minor_version_and_negotiate_protocol_version_validation() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let msg = frame::StartupMessage::with_raw_code(0x0003_0003, Vec::<(&str, &str)>::new());
    let mut buf = BytesMut::from(wire::Encode::encode_to_bytes(&msg, lim).unwrap().as_ref());
    let hs = handshake::Handshake::new(lim);
    let packet = hs.decode(&mut buf).unwrap().unwrap();
    let auth = match hs.step(&packet).unwrap() {
        handshake::HandshakeStep::Authenticate(a) => a,
        other => panic!("expected Authenticate, got {other:?}"),
    };
    assert_eq!(auth.protocol_version(), version::ProtocolVersion::V3_2);

    let neg2_raw = fb.negotiate(2, &[]);
    let neg2 = backend::BackendView::decode(&neg2_raw, version::ProtocolVersion::V3_2).unwrap();
    let auth = match auth.on_backend(&neg2).unwrap() {
        handshake::AuthStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(auth.protocol_version(), version::ProtocolVersion::V3_2);

    let neg1_raw = fb.negotiate(1, &[]);
    let neg1 = backend::BackendView::decode(&neg1_raw, version::ProtocolVersion::V3_2).unwrap();
    let auth = match auth.on_backend(&neg1).unwrap() {
        handshake::AuthStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(auth.protocol_version(), version::ProtocolVersion::V3_0);

    // Negative newest_minor_version rejected.
    let bad_neg = fb.negotiate(-1, &[]);
    assert_eq!(
        backend::BackendView::decode(&bad_neg, version::ProtocolVersion::V3_2),
        Err(error::WireError::InvalidPayload {
            message: error::WireMessageKind::NegotiateProtocolVersion,
            reason: error::PayloadViolation::NegativeNewestMinorVersion,
        })
    );

    // NegotiateProtocolVersion rejected inside Session.
    let mut sess = match auth
        .on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        })
        .unwrap()
    {
        handshake::AuthStep::Ready(s) => s,
        other => panic!("expected Ready, got {other:?}"),
    };
    assert_eq!(
        sess.on_backend(&neg1),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::NegotiateProtocolVersion,
        })
    );
}

#[test]
fn scram_sha_256_plus_detection() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let auth = common::TestSession::authenticate(lim, version::ProtocolVersion::V3_0, &[]);
    assert_eq!(
        auth.channel_binding(),
        handshake::ChannelBindingNotice::None
    );

    let plus_msg = frontend::FrontendView::Password {
        data: b"SCRAM-SHA-256-PLUS\0\x00\x00\x00\x05p=tls",
    };
    let plain_msg = frontend::FrontendView::Password {
        data: b"SCRAM-SHA-256\0\x00\x00\x00\x03n,,",
    };
    assert!(plus_msg.selects_scram_sha_256_plus());
    assert!(!plain_msg.selects_scram_sha_256_plus());
    assert!(!auth.selects_channel_binding(&plus_msg));

    let sasl_raw = fb.sasl(&["SCRAM-SHA-256", backend::SASL_SCRAM_SHA_256_PLUS]);
    let sasl_view = backend::BackendView::decode(&sasl_raw, auth.protocol_version()).unwrap();
    let auth = match auth.on_backend(&sasl_view).unwrap() {
        handshake::AuthStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(
        auth.channel_binding(),
        handshake::ChannelBindingNotice::ScramSha256Plus
    );
    assert!(auth.selects_channel_binding(&plus_msg));
    assert!(!auth.selects_channel_binding(&plain_msg));
    assert!(!auth.selects_channel_binding(&frontend::FrontendView::Terminate));
}

#[test]
fn ssl_policy_accept_upgrades_once_and_declines_repeat_ssl_and_gss() {
    let lim = limits::FrameLimits::default();
    let ssl_bytes = wire::Encode::encode_to_bytes(&frame::SslRequest, lim).unwrap();
    let gss_bytes = wire::Encode::encode_to_bytes(&frame::GssEncRequest, lim).unwrap();

    let hs = handshake::Handshake::with_ssl_policy(lim, handshake::SslPolicy::Accept);
    assert_eq!(hs.ssl_policy(), handshake::SslPolicy::Accept);

    // GSSENCRequest is still declined even when SSL is accepted.
    let mut gss_buf = BytesMut::from(gss_bytes.as_ref());
    let gss_pkt = hs.decode(&mut gss_buf).unwrap().unwrap();
    let hs = match hs.step(&gss_pkt).unwrap() {
        handshake::HandshakeStep::DeclineNegotiation { response, next } => {
            assert_eq!(response, frame::SslResponse::Decline);
            assert_eq!(next.ssl_policy(), handshake::SslPolicy::Accept);
            next
        }
        other => panic!("expected DeclineNegotiation for GSS, got {other:?}"),
    };

    // First SSLRequest upgrades to TLS and yields a Decline post-upgrade Handshake.
    let mut ssl_buf = BytesMut::from(ssl_bytes.as_ref());
    let ssl_pkt = hs.decode(&mut ssl_buf).unwrap().unwrap();
    let post_upgrade = match hs.step(&ssl_pkt).unwrap() {
        handshake::HandshakeStep::UpgradeTls { response, next } => {
            assert_eq!(response, frame::SslResponse::Accept);
            assert_eq!(response.to_byte(), b'S');
            assert_eq!(next.ssl_policy(), handshake::SslPolicy::Decline);
            next
        }
        other => panic!("expected UpgradeTls, got {other:?}"),
    };

    // Second SSLRequest inside the TLS tunnel is declined (no double-TLS loop).
    let mut ssl_buf_2 = BytesMut::from(ssl_bytes.as_ref());
    let ssl_pkt_2 = post_upgrade.decode(&mut ssl_buf_2).unwrap().unwrap();
    match post_upgrade.step(&ssl_pkt_2).unwrap() {
        handshake::HandshakeStep::DeclineNegotiation { response, next } => {
            assert_eq!(response, frame::SslResponse::Decline);
            assert_eq!(next.ssl_policy(), handshake::SslPolicy::Decline);
        }
        other => panic!("expected DeclineNegotiation after upgrade, got {other:?}"),
    }
}

#[test]
fn auth_frontend_and_error_response() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let auth = common::TestSession::authenticate(lim, version::ProtocolVersion::V3_0, &[]);

    // Authenticating::on_frontend allows Password and Terminate, rejects others.
    let auth = match auth
        .on_frontend(&frontend::FrontendView::Password { data: b"secret" })
        .unwrap()
    {
        handshake::AuthFrontendStep::Continue(a) => a,
        other => panic!("expected Continue, got {other:?}"),
    };
    assert_eq!(
        auth.clone().on_frontend(&frontend::FrontendView::Flush),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Authenticating,
            event: error::ProtocolEvent::Flush,
        })
    );
    assert_eq!(
        auth.clone().on_frontend(&frontend::FrontendView::Terminate),
        Ok(handshake::AuthFrontendStep::Terminated)
    );

    // ErrorResponse during Authenticating produces AuthStep::Failed.
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "FATAL"), (b'C', "28P01"), (b'M', "auth failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();
    assert_eq!(
        auth.on_backend(&err_view).unwrap(),
        handshake::AuthStep::Failed {
            sqlstate: Some("28P01".parse().unwrap()),
        }
    );
}
