use bytes::BytesMut;
use pgwire_core::{
    backend, command_tag, error, frame, frontend, handshake, limits, session, version, wire,
};

fn begin_session(
    max_depth: usize,
    proto: version::ProtocolVersion,
    initial_tx: backend::TransactionStatus,
) -> Option<(session::Session, limits::FrameLimits)> {
    let depth_cap = limits::MaxPipelineDepth::new(max_depth).ok()?;
    let lim = limits::FrameLimits::new(limits::MaxFrameBytes::DEFAULT, depth_cap);
    let startup_msg = frame::StartupMessage::new(proto, Vec::<(&str, &str)>::new());
    let encoded = wire::Encode::encode_to_bytes(&startup_msg, lim).ok()?;
    let mut buf = BytesMut::from(encoded.as_ref());
    let packet = handshake::Handshake::new(lim).decode(&mut buf).ok()??;
    let handshake::HandshakeStep::Authenticate(auth) =
        handshake::Handshake::new(lim).step(&packet).ok()?
    else {
        return None;
    };
    let rfq = backend::BackendView::ReadyForQuery { status: initial_tx };
    let handshake::AuthStep::Ready(sess) = auth.on_backend(&rfq).ok()? else {
        return None;
    };

    Some((sess, lim))
}

fn build_backend_view<'a>(
    choice: u8,
    status_raw: u8,
    err_view: &backend::BackendView<'a>,
    notice_view: &backend::BackendView<'a>,
) -> (backend::BackendView<'a>, Option<backend::TransactionStatus>) {
    let next_status = match status_raw % 3 {
        0 => backend::TransactionStatus::Idle,
        1 => backend::TransactionStatus::InTransaction,
        _ => backend::TransactionStatus::Failed,
    };
    let Ok(empty_copy) = backend::CopyResponse::new(backend::CopyFormat::Text, &[]) else {
        return (notice_view.clone(), None);
    };
    match choice % 9 {
        0 => (
            backend::BackendView::ReadyForQuery {
                status: next_status,
            },
            Some(next_status),
        ),
        1 => (
            backend::BackendView::CommandComplete(command_tag::CommandTag::parse("SELECT 1")),
            None,
        ),
        2 => (backend::BackendView::CopyInResponse(empty_copy), None),
        3 => (backend::BackendView::CopyOutResponse(empty_copy), None),
        4 => (err_view.clone(), None),
        5 => (notice_view.clone(), None),
        6 => (backend::BackendView::PortalSuspended, None),
        7 => (backend::BackendView::CopyData { data: &[] }, None),
        _ => (backend::BackendView::CopyDone, None),
    }
}

fn build_frontend_view<'a>(choice: u8, empty: wire::WireStr<'a>) -> frontend::FrontendView<'a> {
    match choice % 11 {
        0 => frontend::FrontendView::Flush,
        1 => frontend::FrontendView::Sync,
        2 => frontend::FrontendView::Parse {
            statement: empty,
            sql: empty,
            param_count: 0,
            raw_param_types: &[],
        },
        3 => frontend::FrontendView::Bind {
            portal: empty,
            statement: empty,
            raw_payload: &[],
        },
        4 => frontend::FrontendView::Describe {
            kind: frontend::TargetKind::Statement,
            name: empty,
        },
        5 => frontend::FrontendView::Execute {
            portal: empty,
            max_rows: 0,
        },
        6 => frontend::FrontendView::Close {
            kind: frontend::TargetKind::Portal,
            name: empty,
        },
        7 => frontend::FrontendView::Query { sql: empty },
        8 => frontend::FrontendView::CopyData { data: &[] },
        9 => frontend::FrontendView::CopyDone,
        _ => frontend::FrontendView::CopyFail { message: empty },
    }
}

fn check_unsolicited_rfq_rejected(
    proto: version::ProtocolVersion,
    initial_tx: backend::TransactionStatus,
    rfq_status: backend::TransactionStatus,
) {
    let Some((mut sess, _lim)) = begin_session(2, proto, initial_tx) else {
        return;
    };

    assert_eq!(sess.pending_ready_for_queries(), 0);
    let snapshot = sess.clone();
    let rfq = backend::BackendView::ReadyForQuery { status: rfq_status };
    let res = sess.on_backend(&rfq);

    assert!(matches!(
        res,
        Err(error::WireError::InvalidProtocolState { .. })
    ));
    assert_eq!(sess, snapshot);
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(6)]
fn verify_unsolicited_rfq_rejected() {
    let proto = if kani::any() {
        version::ProtocolVersion::V3_0
    } else {
        version::ProtocolVersion::V3_2
    };
    let initial_tx_raw: u8 = kani::any();
    let rfq_raw: u8 = kani::any();
    kani::assume(initial_tx_raw < 3);
    kani::assume(rfq_raw < 3);

    let initial_tx = match initial_tx_raw {
        0 => backend::TransactionStatus::Idle,
        1 => backend::TransactionStatus::InTransaction,
        _ => backend::TransactionStatus::Failed,
    };
    let rfq_status = match rfq_raw {
        0 => backend::TransactionStatus::Idle,
        1 => backend::TransactionStatus::InTransaction,
        _ => backend::TransactionStatus::Failed,
    };

    check_unsolicited_rfq_rejected(proto, initial_tx, rfq_status);
}

#[cfg(kani)]
#[kani::proof]
#[kani::unwind(8)]
fn verify_typestate_tx_status_and_pipeline_depth() {
    let max_depth: usize = kani::any();
    kani::assume((1..=4).contains(&max_depth));

    let proto = if kani::any() {
        version::ProtocolVersion::V3_0
    } else {
        version::ProtocolVersion::V3_2
    };
    let initial_tx_raw: u8 = kani::any();
    kani::assume(initial_tx_raw < 3);
    let initial_tx = match initial_tx_raw {
        0 => backend::TransactionStatus::Idle,
        1 => backend::TransactionStatus::InTransaction,
        _ => backend::TransactionStatus::Failed,
    };

    let Some((mut sess, lim)) = begin_session(max_depth, proto, initial_tx) else {
        return;
    };
    let Ok(empty) = wire::WireStr::new("") else {
        return;
    };
    let Ok(err_raw) = frame::RawFrame::from_payload(backend::BE_ERROR_RESPONSE, [0u8], lim) else {
        return;
    };
    let Ok(err_view) = backend::BackendView::decode(&err_raw, proto) else {
        return;
    };
    let Ok(notice_raw) = frame::RawFrame::from_payload(backend::BE_NOTICE_RESPONSE, [0u8], lim)
    else {
        return;
    };
    let Ok(notice_view) = backend::BackendView::decode(&notice_raw, proto) else {
        return;
    };

    let mut step = 0usize;
    while step <= max_depth {
        let before_tx = sess.tx_status();
        let is_backend: bool = kani::any();
        let choice: u8 = kani::any();

        if is_backend {
            kani::assume(choice < 9);
            let status_raw: u8 = kani::any();
            kani::assume(status_raw < 3);
            let (be_msg, expected_rfq_tx) =
                build_backend_view(choice, status_raw, &err_view, &notice_view);
            let pending_before = sess.pending_ready_for_queries();
            let mut next = sess.clone();

            match next.on_backend(&be_msg) {
                Ok(session::SessionTransition::Continue(_)) => {
                    sess = next;
                    match expected_rfq_tx {
                        Some(tx) => {
                            assert!(pending_before > 0);
                            assert_eq!(sess.tx_status(), tx);
                        }
                        None => assert_eq!(sess.tx_status(), before_tx),
                    }
                }
                Err(error::WireError::InvalidProtocolState { .. }) if expected_rfq_tx.is_some() => {
                    assert_eq!(pending_before, 0);
                    assert_eq!(next, sess);
                }
                _ => {}
            }
        } else {
            kani::assume(choice < 11);
            let fe_msg = build_frontend_view(choice, empty);
            let mut next = sess.clone();

            if let Ok(session::SessionTransition::Continue(_)) = next.on_frontend(&fe_msg) {
                sess = next;
            }

            assert_eq!(sess.tx_status(), before_tx);
        }

        if let session::Exchange::Extended(pipeline) = sess.exchange() {
            assert!(pipeline.depth() <= max_depth);
            assert!(pipeline.in_flight_syncs() <= max_depth);
        }

        assert!(sess.pending_ready_for_queries() <= max_depth);
        step += 1;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unsolicited_rfq_rejected_for_v30_and_v32() {
        let statuses = [
            backend::TransactionStatus::Idle,
            backend::TransactionStatus::InTransaction,
            backend::TransactionStatus::Failed,
        ];

        for proto in [
            version::ProtocolVersion::V3_0,
            version::ProtocolVersion::V3_2,
        ] {
            for init in statuses {
                for rfq in statuses {
                    check_unsolicited_rfq_rejected(proto, init, rfq);
                }
            }
        }
    }

    #[test]
    fn views_construct_without_panic() {
        let lim = limits::FrameLimits::default();
        let err_raw =
            frame::RawFrame::from_payload(backend::BE_ERROR_RESPONSE, [0u8], lim).unwrap();
        let err_view =
            backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();
        let notice_raw =
            frame::RawFrame::from_payload(backend::BE_NOTICE_RESPONSE, [0u8], lim).unwrap();
        let notice_view =
            backend::BackendView::decode(&notice_raw, version::ProtocolVersion::V3_0).unwrap();
        let empty = wire::WireStr::new("").unwrap();

        for c in 0u8..11u8 {
            for s in 0u8..3u8 {
                let _ = build_backend_view(c, s, &err_view, &notice_view);
            }
            let _ = build_frontend_view(c, empty);
        }
    }
}
