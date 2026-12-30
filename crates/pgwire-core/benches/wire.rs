//! `divan` microbenchmarks covering `pgwire-core` frame decode/encode and `Session` transitions.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use bytes::BytesMut;
use pgwire_core::{
    backend, command_tag, frame, frontend, handshake, limits, session, version, wire,
};

fn main() {
    divan::main();
}

fn ready_session(lim: limits::FrameLimits) -> session::Session {
    let startup =
        frame::StartupMessage::new(version::ProtocolVersion::V3_0, Vec::<(&str, &str)>::new());
    let encoded = wire::Encode::encode_to_bytes(&startup, lim).unwrap();
    let mut buf = BytesMut::from(encoded.as_ref());
    let packet = handshake::Handshake::new(lim)
        .decode(&mut buf)
        .unwrap()
        .unwrap();
    let handshake::HandshakeStep::Authenticate(auth) =
        handshake::Handshake::new(lim).step(&packet).unwrap()
    else {
        panic!("expected Authenticate");
    };
    let handshake::AuthStep::Ready(sess) = auth
        .on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        })
        .unwrap()
    else {
        panic!("expected Ready");
    };

    sess
}

#[divan::bench]
fn decode_encode_raw_frame(bencher: divan::Bencher) {
    let lim = limits::FrameLimits::default();
    let payload = b"SELECT id, val FROM accounts WHERE id = 42\0";
    let raw = frame::RawFrame::from_payload(frontend::FE_QUERY, payload, lim).unwrap();
    let encoded = wire::Encode::encode_to_bytes(&raw, lim).unwrap();

    bencher.bench_local(|| {
        let mut src = BytesMut::from(encoded.as_ref());
        let decoded = frame::RawFrame::decode(&mut src, lim).unwrap().unwrap();
        let mut dst = BytesMut::with_capacity(encoded.len());
        wire::Encode::encode(&decoded, &mut dst, lim).unwrap();
        divan::black_box(dst)
    });
}

#[divan::bench]
fn session_simple_query_cycle(bencher: divan::Bencher) {
    let lim = limits::FrameLimits::default();
    let base = ready_session(lim);
    let sql = wire::WireStr::new("SELECT 1").unwrap();
    let q = frontend::FrontendView::Query { sql };
    let cc = backend::BackendView::CommandComplete(command_tag::CommandTag::parse("SELECT 1"));
    let rfq = backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    };

    bencher.bench_local(|| {
        let mut sess = base.clone();
        for _ in 0..32 {
            let _ = sess.on_frontend(&q).unwrap();
            let _ = sess.on_backend(&cc).unwrap();
            let _ = sess.on_backend(&rfq).unwrap();
        }
        divan::black_box(sess.tx_status())
    });
}

#[divan::bench]
fn session_extended_pipeline_cycle(bencher: divan::Bencher) {
    let lim = limits::FrameLimits::default();
    let base = ready_session(lim);
    let name = wire::WireStr::new("s1").unwrap();
    let sql = wire::WireStr::new("SELECT 1").unwrap();
    let parse = frontend::FrontendView::Parse {
        statement: name,
        sql,
        param_count: 0,
        raw_param_types: &[],
    };
    let bind = frontend::FrontendView::Bind {
        portal: name,
        statement: name,
        raw_payload: &[],
    };
    let exec = frontend::FrontendView::Execute {
        portal: name,
        max_rows: 0,
    };
    let sync = frontend::FrontendView::Sync;
    let cc = backend::BackendView::CommandComplete(command_tag::CommandTag::parse("SELECT 1"));
    let rfq = backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    };

    bencher.bench_local(|| {
        let mut sess = base.clone();
        for _ in 0..16 {
            let _ = sess.on_frontend(&parse).unwrap();
            let _ = sess.on_frontend(&bind).unwrap();
            let _ = sess.on_frontend(&exec).unwrap();
            let _ = sess.on_frontend(&sync).unwrap();
            let _ = sess
                .on_backend(&backend::BackendView::ParseComplete)
                .unwrap();
            let _ = sess
                .on_backend(&backend::BackendView::BindComplete)
                .unwrap();
            let _ = sess.on_backend(&cc).unwrap();
            let _ = sess.on_backend(&rfq).unwrap();
        }
        divan::black_box(sess.pending_ready_for_queries())
    });
}
