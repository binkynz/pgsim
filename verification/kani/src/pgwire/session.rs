use bytes::BytesMut;
use pgwire_core::{
    backend, command_tag, frame, frontend, handshake, limits, session, version, wire,
};

fn begin_session(
    max_depth: usize,
    initial_tx: backend::TransactionStatus,
) -> Option<(session::Session, limits::FrameLimits)> {
    let depth_cap = limits::MaxPipelineDepth::new(max_depth).ok()?;
    let lim = limits::FrameLimits::new(limits::MaxFrameBytes::DEFAULT, depth_cap);
    let startup_msg =
        frame::StartupMessage::new(version::ProtocolVersion::V3_0, Vec::<(&str, &str)>::new());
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

fn build_symbolic_backend_view<'a>(
    choice: u8,
    err_view: &backend::BackendView<'a>,
    notice_view: &backend::BackendView<'a>,
) -> (backend::BackendView<'a>, bool) {
    let next_status = match choice % 3 {
        0 => backend::TransactionStatus::Idle,
        1 => backend::TransactionStatus::InTransaction,
        _ => backend::TransactionStatus::Failed,
    };
    let is_rfq = matches!(choice % 9, 0);
    let empty_copy = backend::CopyResponse::new(backend::CopyFormat::Text, &[]).unwrap();
    let view = match choice % 9 {
        0 => backend::BackendView::ReadyForQuery {
            status: next_status,
        },
        1 => backend::BackendView::CommandComplete(command_tag::CommandTag::parse("SELECT 1")),
        2 => backend::BackendView::CopyInResponse(empty_copy),
        3 => backend::BackendView::CopyOutResponse(empty_copy),
        4 => err_view.clone(),
        5 => notice_view.clone(),
        6 => backend::BackendView::PortalSuspended,
        7 => backend::BackendView::CopyData { data: &[] },
        _ => backend::BackendView::CopyDone,
    };

    (view, is_rfq)
}

fn build_symbolic_frontend_view<'a>(
    choice: u8,
    empty: wire::WireStr<'a>,
) -> frontend::FrontendView<'a> {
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

#[kani::proof]
#[kani::unwind(8)]
fn verify_typestate_tx_status_and_pipeline_depth() {
    let max_depth: usize = kani::any();
    kani::assume((1..=4).contains(&max_depth));
    let Some((mut sess, lim)) = begin_session(max_depth, backend::TransactionStatus::InTransaction)
    else {
        return;
    };
    let Ok(empty) = wire::WireStr::new("") else {
        return;
    };
    let Ok(err_raw) = frame::RawFrame::from_payload(backend::BE_ERROR_RESPONSE, [0u8], lim) else {
        return;
    };
    let Ok(err_view) = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0)
    else {
        return;
    };
    let Ok(notice_raw) = frame::RawFrame::from_payload(backend::BE_NOTICE_RESPONSE, [0u8], lim)
    else {
        return;
    };
    let Ok(notice_view) = backend::BackendView::decode(&notice_raw, version::ProtocolVersion::V3_0)
    else {
        return;
    };

    let mut step = 0usize;
    while step <= max_depth {
        let before_tx = sess.tx_status();
        let is_backend: bool = kani::any();
        let choice: u8 = kani::any();

        if is_backend {
            let (be_msg, is_rfq) = build_symbolic_backend_view(choice, &err_view, &notice_view);
            let mut next = sess.clone();

            if let Ok(session::SessionTransition::Continue(_)) = next.on_backend(&be_msg) {
                sess = next;
                if !is_rfq {
                    assert_eq!(sess.tx_status(), before_tx);
                }
            }
        } else {
            let fe_msg = build_symbolic_frontend_view(choice, empty);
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
