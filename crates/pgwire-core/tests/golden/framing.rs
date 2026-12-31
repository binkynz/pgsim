use bytes::{BufMut, BytesMut};
use pgwire_core::{
    backend, cancel, error, frame, frontend, limits, session, sqlstate, version, wire,
};

use crate::common;

#[test]
fn streaming_byte_by_byte_and_limits_rejection() {
    let lim = common::make_limits(128, 3);
    let fb = common::FrameBuilder::new(lim);
    let mut wire_buf = BytesMut::new();

    for raw in [
        frame::RawFrame::from_payload(backend::BE_PARSE_COMPLETE, [], lim).unwrap(),
        frame::RawFrame::from_payload(backend::BE_BIND_COMPLETE, [], lim).unwrap(),
        frame::RawFrame::from_payload(backend::BE_COMMAND_COMPLETE, b"INSERT 0 1\0", lim).unwrap(),
        fb.error(
            backend::BE_ERROR_RESPONSE,
            &[
                (b'S', "ERROR"),
                (b'C', sqlstate::SqlState::SERIALIZATION_FAILURE.as_str()),
                (b'M', "could not serialize access"),
            ],
        ),
        frame::RawFrame::from_payload(backend::BE_READY_FOR_QUERY, *b"E", lim).unwrap(),
    ] {
        wire::Encode::encode(&raw, &mut wire_buf, lim).unwrap();
    }

    let frames = common::decode_all_byte_by_byte(&wire_buf, lim);
    assert_eq!(frames.len(), 5);

    match backend::BackendView::decode(&frames[3], version::ProtocolVersion::V3_0).unwrap() {
        backend::BackendView::ErrorResponse(fields) => {
            assert_eq!(
                fields.sqlstate(),
                Some(sqlstate::SqlState::SERIALIZATION_FAILURE)
            );
            assert_eq!(fields.message(), Some("could not serialize access"));
            assert_eq!(fields.severity(), Some("ERROR"));
        }
        other => panic!("expected ErrorResponse, got {other:?}"),
    }

    // Length < 4 rejected on 5-byte header.
    let mut too_small = BytesMut::from(&[b'Q', 0, 0, 0, 3][..]);
    assert_eq!(
        frame::RawFrame::decode(&mut too_small, lim),
        Err(error::WireError::LengthTooSmall { length: 3 })
    );

    // Length > max_frame_bytes rejected on 5-byte header without waiting for body.
    let mut too_large = BytesMut::from(&[b'Q', 0x7f, 0xff, 0xff, 0xff][..]);
    assert_eq!(
        frame::RawFrame::decode(&mut too_large, lim),
        Err(error::WireError::FrameTooLarge {
            length: 0x7fff_ffff,
            limit: 128,
        })
    );

    // Pipeline depth cap enforced without exceeding max_pipeline_depth.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    for _ in 0..3 {
        match sess.on_frontend(&frontend::FrontendView::Flush).unwrap() {
            session::SessionTransition::Continue(_) => {}
            other => panic!("expected Continue, got {other:?}"),
        }
    }

    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Flush),
        Err(error::WireError::PipelineTooDeep { depth: 4, limit: 3 })
    );
}

#[test]
fn raw_frame_from_payload_rejects_oversized_before_alloc() {
    let lim = common::make_limits(16, 4);
    let payload = [0u8; 13];
    assert_eq!(
        frame::RawFrame::from_payload(backend::BE_COPY_DATA, payload, lim),
        Err(error::WireError::FrameTooLarge {
            length: 17,
            limit: 16,
        })
    );
}

#[test]
fn parameter_description_length_and_copy_format_validation() {
    let lim = limits::FrameLimits::default();

    let mut bad_pd = BytesMut::new();
    bad_pd.put_i16(2);
    bad_pd.put_u32(23);
    let raw_pd =
        frame::RawFrame::from_payload(backend::BE_PARAMETER_DESCRIPTION, bad_pd.freeze(), lim)
            .unwrap();
    assert_eq!(
        backend::BackendView::decode(&raw_pd, version::ProtocolVersion::V3_0),
        Err(error::WireError::InvalidPayload {
            message: error::WireMessageKind::ParameterDescription,
            reason: error::PayloadViolation::ParameterOidLengthMismatch,
        })
    );

    assert_eq!(
        backend::CopyFormat::from_i16(-1),
        Err(error::WireError::InvalidCopyFormat(-1))
    );
    assert_eq!(
        backend::CopyFormat::from_i16(256),
        Err(error::WireError::InvalidCopyFormat(256))
    );
    assert_eq!(
        backend::CopyFormat::from_byte(2),
        Err(error::WireError::InvalidCopyFormat(2))
    );
}

#[test]
fn copy_response_invalid_column_format_and_v3_2_backend_key_data() {
    let lim = limits::FrameLimits::default();

    for tag in [
        backend::BE_COPY_IN_RESPONSE,
        backend::BE_COPY_OUT_RESPONSE,
        backend::BE_COPY_BOTH_RESPONSE,
    ] {
        let mut p = BytesMut::new();
        p.put_u8(backend::COPY_FORMAT_TEXT);
        p.put_i16(2);
        p.put_i16(0);
        p.put_i16(2);
        let raw = frame::RawFrame::from_payload(tag, p.freeze(), lim).unwrap();
        assert_eq!(
            backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0),
            Err(error::WireError::InvalidCopyFormat(2))
        );
    }

    assert_eq!(i16::from(backend::CopyFormat::Text), 0);
    assert_eq!(i16::from(backend::CopyFormat::Binary), 1);

    // Variable-length BackendKeyData decodes under V3_2.
    let fb = common::FrameBuilder::new(lim);
    let raw_key32 = fb.backend_key_data(cancel::BackendPid(999), &[0x5au8; 32]);

    match backend::BackendView::decode(&raw_key32, version::ProtocolVersion::V3_2).unwrap() {
        backend::BackendView::BackendKeyData(bk) => {
            assert_eq!(bk.pid, cancel::BackendPid(999));
            assert_eq!(bk.secret.as_bytes(), &[0x5au8; 32]);
        }
        other => panic!("expected BackendKeyData, got {other:?}"),
    }
}
