use bytes::{BufMut, Bytes, BytesMut};
use pgwire_core::{backend, cancel, error, frame, frontend, limits, version, wire};

#[test]
fn wire_str_rejects_interior_nul() {
    assert_eq!(
        wire::WireStr::new("ab\0cd"),
        Err(error::WireError::InteriorNullByte)
    );
    assert_eq!(wire::WireStr::new("clean").unwrap().as_str(), "clean");
}

#[test]
fn cstr_missing_nul_and_invalid_utf8_rejected() {
    let lim = limits::FrameLimits::default();

    let missing_nul = frame::RawFrame::from_payload(frontend::FE_QUERY, b"SELECT 1", lim).unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&missing_nul),
        Err(error::WireError::MissingNullTerminator)
    );

    let bad_utf8 =
        frame::RawFrame::from_payload(frontend::FE_QUERY, [0xff, 0xfe, 0x00], lim).unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&bad_utf8),
        Err(error::WireError::InvalidUtf8)
    );
}

#[test]
fn enum_byte_decoders_reject_invalid_tags() {
    assert_eq!(
        frontend::TargetKind::from_byte(b'X'),
        Err(error::WireError::InvalidTargetKind(b'X'))
    );
    assert_eq!(
        frame::SslResponse::from_byte(b'X'),
        Err(error::WireError::InvalidSslResponse(b'X'))
    );
    assert_eq!(
        backend::TransactionStatus::from_byte(b'X'),
        Err(error::WireError::InvalidTransactionStatus(b'X'))
    );
}

#[test]
fn cancel_request_key_length_bounds_and_length_overflow_contract() {
    let lim = limits::FrameLimits::default();

    assert_eq!(
        cancel::CancelKey::from_request(Bytes::from_static(&[1, 2, 3])),
        Err(error::WireError::InvalidCancelRequestKeyLength { len: 3 })
    );
    assert_eq!(
        cancel::CancelKey::from_request(Bytes::from(vec![1u8; 257])),
        Err(error::WireError::InvalidCancelRequestKeyLength { len: 257 })
    );

    // Wire-level CancelRequest with 3-byte secret triggers InvalidCancelRequestKeyLength.
    let mut short_cancel = BytesMut::new();
    short_cancel.put_u32(12 + 3);
    short_cancel.put_u32(frame::CANCEL_REQUEST_CODE);
    short_cancel.put_i32(42);
    short_cancel.extend_from_slice(&[1, 2, 3]);
    assert_eq!(
        frame::StartupPacket::decode(&mut short_cancel, lim),
        Err(error::WireError::InvalidCancelRequestKeyLength { len: 3 })
    );

    // On 64-bit targets `usize` cannot overflow from a valid `u32` frame header;
    // verify the variant contract directly.
    assert_eq!(
        error::WireError::LengthOverflow.to_string(),
        "frame length overflow"
    );
}

#[test]
fn unknown_tag_passthrough_for_frontend_and_backend() {
    let lim = limits::FrameLimits::default();
    let payload = [0xde, 0xad, 0xbe, 0xef];

    let fe_raw = frame::RawFrame::from_payload(b'z', payload, lim).unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&fe_raw).unwrap(),
        frontend::FrontendView::Other {
            tag: b'z',
            payload: &payload,
        }
    );

    let be_raw = frame::RawFrame::from_payload(b'z', payload, lim).unwrap();
    assert_eq!(
        backend::BackendView::decode(&be_raw, version::ProtocolVersion::V3_0).unwrap(),
        backend::BackendView::Other {
            tag: b'z',
            payload: &payload,
        }
    );
}
