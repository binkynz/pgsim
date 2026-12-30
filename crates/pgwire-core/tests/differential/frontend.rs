use bytes::BytesMut;
use pgwire_core::{cancel, frame, frontend, limits, version, wire};
use postgres_protocol::{IsNull, message::frontend as pg_frontend};

use crate::common;

#[test]
fn query_and_control() {
    let lim = limits::FrameLimits::default();

    bolero::check!().with_type::<String>().for_each(|sql_raw| {
        let sql = common::sanitize_cstr(sql_raw);

        let mut buf = BytesMut::new();
        pg_frontend::query(&sql, &mut buf).unwrap();
        let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

        match frontend::FrontendView::decode(&raw).unwrap() {
            frontend::FrontendView::Query { sql: decoded_sql } => {
                assert_eq!(decoded_sql.as_str(), sql);
                let reenc =
                    wire::Encode::encode_to_bytes(&frontend::SimpleQuery::new(decoded_sql), lim)
                        .unwrap();
                assert_eq!(reenc.as_ref(), raw.as_wire_bytes());
            }
            other => panic!("expected Query, got {other:?}"),
        }
    });

    let mut buf = BytesMut::new();
    pg_frontend::flush(&mut buf);
    let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&raw).unwrap(),
        frontend::FrontendView::Flush
    );

    let mut buf = BytesMut::new();
    pg_frontend::sync(&mut buf);
    let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&raw).unwrap(),
        frontend::FrontendView::Sync
    );
    assert_eq!(
        wire::Encode::encode_to_bytes(&frontend::SyncFrame, lim)
            .unwrap()
            .as_ref(),
        raw.as_wire_bytes()
    );

    let mut buf = BytesMut::new();
    pg_frontend::terminate(&mut buf);
    let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&raw).unwrap(),
        frontend::FrontendView::Terminate
    );
    assert_eq!(
        wire::Encode::encode_to_bytes(&frontend::TerminateFrame, lim)
            .unwrap()
            .as_ref(),
        raw.as_wire_bytes()
    );
}

#[test]
fn extended_query() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(
            String,
            String,
            String,
            Vec<u32>,
            i32,
            bool,
            Vec<i16>,
            Vec<Option<Vec<u8>>>,
            Vec<i16>,
        )>()
        .for_each(
            |(
                stmt_raw,
                portal_raw,
                sql_raw,
                oids,
                max_rows,
                is_stmt,
                param_formats_raw,
                params_raw,
                result_formats_raw,
            )| {
                let stmt = common::sanitize_cstr(stmt_raw);
                let portal = common::sanitize_cstr(portal_raw);
                let sql = common::sanitize_cstr(sql_raw);
                let oids: Vec<u32> = oids.iter().copied().take(16).collect();
                let target = if *is_stmt {
                    frontend::TargetKind::Statement
                } else {
                    frontend::TargetKind::Portal
                };
                let param_formats: Vec<i16> = param_formats_raw
                    .iter()
                    .take(8)
                    .map(|f| (f & 1).abs())
                    .collect();
                let params: Vec<Option<&[u8]>> = params_raw
                    .iter()
                    .take(8)
                    .map(|p| p.as_deref().map(|b| &b[..b.len().min(16)]))
                    .collect();
                let result_formats: Vec<i16> = result_formats_raw
                    .iter()
                    .take(8)
                    .map(|f| (f & 1).abs())
                    .collect();

                let mut buf = BytesMut::new();
                pg_frontend::parse(&stmt, &sql, oids.iter().copied(), &mut buf).unwrap();
                let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

                match frontend::FrontendView::decode(&raw).unwrap() {
                    frontend::FrontendView::Parse {
                        statement,
                        sql: decoded_sql,
                        param_count,
                        raw_param_types,
                    } => {
                        assert_eq!(statement.as_str(), stmt);
                        assert_eq!(decoded_sql.as_str(), sql);
                        assert_eq!(usize::from(param_count), oids.len());
                        let decoded_oids: Vec<u32> = raw_param_types
                            .as_chunks::<4>()
                            .0
                            .iter()
                            .map(|c| u32::from_be_bytes(*c))
                            .collect();
                        assert_eq!(decoded_oids, oids);
                    }
                    other => panic!("expected Parse, got {other:?}"),
                }

                for is_describe in [true, false] {
                    let mut buf = BytesMut::new();

                    if is_describe {
                        pg_frontend::describe(target.to_byte(), &portal, &mut buf).unwrap();
                    } else {
                        pg_frontend::close(target.to_byte(), &portal, &mut buf).unwrap();
                    }

                    let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

                    match (is_describe, frontend::FrontendView::decode(&raw).unwrap()) {
                        (true, frontend::FrontendView::Describe { kind, name })
                        | (false, frontend::FrontendView::Close { kind, name }) => {
                            assert_eq!(kind, target);
                            assert_eq!(name.as_str(), portal);
                        }
                        other => panic!("unexpected Describe/Close view: {other:?}"),
                    }
                }

                let mut buf = BytesMut::new();
                pg_frontend::execute(&portal, *max_rows, &mut buf).unwrap();
                let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

                match frontend::FrontendView::decode(&raw).unwrap() {
                    frontend::FrontendView::Execute {
                        portal: decoded_portal,
                        max_rows: decoded_max,
                    } => {
                        assert_eq!(decoded_portal.as_str(), portal);
                        assert_eq!(decoded_max, *max_rows);
                    }
                    other => panic!("expected Execute, got {other:?}"),
                }

                let mut buf = BytesMut::new();
                pg_frontend::bind(
                    &portal,
                    &stmt,
                    param_formats,
                    params,
                    |v, out| match v {
                        Some(b) => {
                            out.extend_from_slice(b);
                            Ok(IsNull::No)
                        }
                        None => Ok(IsNull::Yes),
                    },
                    result_formats,
                    &mut buf,
                )
                .map_err(|_| "postgres-protocol bind failed")
                .unwrap();
                let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

                match frontend::FrontendView::decode(&raw).unwrap() {
                    frontend::FrontendView::Bind {
                        portal: decoded_portal,
                        statement: decoded_stmt,
                        raw_payload,
                    } => {
                        assert_eq!(decoded_portal.as_str(), portal);
                        assert_eq!(decoded_stmt.as_str(), stmt);
                        assert_eq!(raw_payload, raw.payload());
                    }
                    other => panic!("expected Bind, got {other:?}"),
                }
            },
        );
}

#[test]
fn copy_and_password() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(Vec<u8>, String)>()
        .for_each(|(copy_bytes, msg_raw)| {
            let msg = common::sanitize_cstr(msg_raw);

            let mut buf = BytesMut::new();
            pg_frontend::CopyData::new(copy_bytes.as_slice())
                .unwrap()
                .write(&mut buf);
            let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
            assert_eq!(
                frontend::FrontendView::decode(&raw).unwrap(),
                frontend::FrontendView::CopyData {
                    data: copy_bytes.as_slice(),
                }
            );

            let mut buf = BytesMut::new();
            pg_frontend::copy_fail(&msg, &mut buf).unwrap();
            let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();

            match frontend::FrontendView::decode(&raw).unwrap() {
                frontend::FrontendView::CopyFail { message } => {
                    assert_eq!(message.as_str(), msg);
                }
                other => panic!("expected CopyFail, got {other:?}"),
            }

            let mut buf = BytesMut::new();
            pg_frontend::password_message(msg.as_bytes(), &mut buf).unwrap();
            let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
            let mut expected = msg.as_bytes().to_vec();
            expected.push(0);
            assert_eq!(
                frontend::FrontendView::decode(&raw).unwrap(),
                frontend::FrontendView::Password {
                    data: expected.as_slice(),
                }
            );
        });

    let mut buf = BytesMut::new();
    pg_frontend::copy_done(&mut buf);
    let raw = frame::RawFrame::decode(&mut buf, lim).unwrap().unwrap();
    assert_eq!(
        frontend::FrontendView::decode(&raw).unwrap(),
        frontend::FrontendView::CopyDone
    );
}

#[test]
fn startup_and_cancel() {
    let lim = limits::FrameLimits::default();

    bolero::check!()
        .with_type::<(i32, [u8; 4], String, String)>()
        .for_each(|(pid, key, user_raw, app_raw)| {
            let user = common::sanitize_cstr(user_raw);
            let app = common::sanitize_cstr(app_raw);

            let mut buf = BytesMut::new();
            pg_frontend::startup_message(
                [("user", user.as_str()), ("application_name", app.as_str())],
                &mut buf,
            )
            .unwrap();
            let packet = frame::StartupPacket::decode(&mut buf, lim)
                .unwrap()
                .unwrap();
            assert!(buf.is_empty());

            match packet.as_view() {
                frame::StartupView::Startup {
                    version: ver,
                    params,
                    ..
                } => {
                    assert_eq!(ver, version::ProtocolVersion::V3_0);
                    assert_eq!(params.user(), Some(user.as_str()));
                    assert_eq!(params.application_name(), Some(app.as_str()));
                }
                other => panic!("expected Startup, got {other:?}"),
            }

            let mut buf = BytesMut::new();
            pg_frontend::cancel_request(*pid, i32::from_be_bytes(*key), &mut buf);
            let packet = frame::StartupPacket::decode(&mut buf, lim)
                .unwrap()
                .unwrap();

            match packet.as_view() {
                frame::StartupView::CancelRequest(req) => {
                    assert_eq!(req.pid, cancel::BackendPid(*pid));
                    assert_eq!(req.secret.as_bytes(), key);
                }
                other => panic!("expected CancelRequest, got {other:?}"),
            }
        });

    let mut buf = BytesMut::new();
    pg_frontend::ssl_request(&mut buf);
    let packet = frame::StartupPacket::decode(&mut buf, lim)
        .unwrap()
        .unwrap();
    assert_eq!(packet.as_view(), frame::StartupView::SslRequest);
}
