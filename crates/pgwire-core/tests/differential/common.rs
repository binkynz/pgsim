use bytes::{BufMut, BytesMut};
use fallible_iterator::FallibleIterator;
use pgwire_core::{backend, frame, limits, version};
use postgres_protocol::message::backend as pg_backend;

pub fn sanitize_cstr(s: &str) -> String {
    s.chars().filter(|&c| c != '\0').collect()
}

pub fn encode_frame_bytes(tag: u8, payload: &[u8]) -> BytesMut {
    let mut buf = BytesMut::with_capacity(5 + payload.len());
    buf.put_u8(tag);
    buf.put_u32(u32::try_from(4 + payload.len()).unwrap());
    buf.put_slice(payload);
    buf
}

pub fn encode_error_frame(tag: u8, fields: &[(u8, &str)]) -> BytesMut {
    let mut p = BytesMut::new();

    for (code, val) in fields {
        p.put_u8(*code);
        p.put_slice(val.as_bytes());
        p.put_u8(0);
    }

    p.put_u8(0);
    encode_frame_bytes(tag, &p)
}

pub fn encode_sasl_frame(mechs: &[&str]) -> BytesMut {
    let mut p = BytesMut::new();
    p.put_u32(backend::AUTH_SASL);

    for mech in mechs {
        p.put_slice(mech.as_bytes());
        p.put_u8(0);
    }

    p.put_u8(0);
    encode_frame_bytes(backend::BE_AUTHENTICATION, &p)
}

pub fn encode_backend_key_frame(pid: i32, secret: &[u8]) -> BytesMut {
    let mut p = BytesMut::with_capacity(4 + secret.len());
    p.put_i32(pid);
    p.put_slice(secret);
    encode_frame_bytes(backend::BE_BACKEND_KEY_DATA, &p)
}

pub fn encode_parameter_status_frame(name: &str, value: &str) -> BytesMut {
    let mut p = BytesMut::with_capacity(name.len() + value.len() + 2);
    p.put_slice(name.as_bytes());
    p.put_u8(0);
    p.put_slice(value.as_bytes());
    p.put_u8(0);
    encode_frame_bytes(backend::BE_PARAMETER_STATUS, &p)
}

pub fn encode_notification_frame(pid: i32, channel: &str, payload: &str) -> BytesMut {
    let mut p = BytesMut::with_capacity(4 + channel.len() + payload.len() + 2);
    p.put_i32(pid);
    p.put_slice(channel.as_bytes());
    p.put_u8(0);
    p.put_slice(payload.as_bytes());
    p.put_u8(0);
    encode_frame_bytes(backend::BE_NOTIFICATION_RESPONSE, &p)
}

pub fn collect_pg_error_fields(mut fields: pg_backend::ErrorFields<'_>) -> Vec<(u8, String)> {
    let mut out = Vec::new();

    while let Some(f) = fields.next().unwrap() {
        let value = std::str::from_utf8(f.value_bytes()).unwrap().to_owned();
        out.push((f.type_(), value));
    }

    out
}

pub fn decode_pair(
    wire: &mut BytesMut,
    lim: limits::FrameLimits,
) -> (frame::RawFrame, pg_backend::Message) {
    let mut pg_buf = wire.clone();
    let raw = frame::RawFrame::decode(wire, lim).unwrap().unwrap();
    let pg_msg = pg_backend::Message::parse(&mut pg_buf).unwrap().unwrap();

    assert!(wire.is_empty());
    assert!(pg_buf.is_empty());
    (raw, pg_msg)
}

pub fn decode_backend_v3_0(
    wire: &mut BytesMut,
    lim: limits::FrameLimits,
) -> (frame::RawFrame, pg_backend::Message) {
    let (raw, pg_msg) = decode_pair(wire, lim);
    let _ = backend::BackendView::decode(&raw, version::ProtocolVersion::V3_0).unwrap();
    (raw, pg_msg)
}
