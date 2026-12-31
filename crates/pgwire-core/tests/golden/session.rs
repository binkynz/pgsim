use bytes::{Bytes, BytesMut};
use pgwire_core::{
    backend, cancel, command_tag, error, frame, frontend, limits, session, version, wire,
};

use crate::common;

#[test]
fn simple_query_and_interleaved_async_messages() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    assert_eq!(sess.exchange(), session::Exchange::Idle);

    let q_raw = wire::Encode::encode_to_bytes(
        &frontend::SimpleQuery::new(wire::WireStr::new("BEGIN; SELECT 1").unwrap()),
        lim,
    )
    .unwrap();
    let mut q_buf = BytesMut::from(q_raw.as_ref());
    let q_frame = sess.decode_frame(&mut q_buf).unwrap().unwrap();
    let q_view = frontend::FrontendView::decode(&q_frame).unwrap();
    assert_eq!(sess.step_fe(&q_view), session::FrontendEvent::SimpleQuery);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    let notice_raw = fb.error(
        backend::BE_NOTICE_RESPONSE,
        &[
            (b'S', "NOTICE"),
            (b'V', "NOTICE"),
            (b'C', "00000"),
            (b'M', "async notice"),
        ],
    );
    let notif_raw = fb.notification(77, "events", "tick");
    let param_raw = fb.parameter_status("TimeZone", "UTC");

    for raw in [&notif_raw, &notice_raw, &param_raw] {
        let view = backend::BackendView::decode(raw, sess.info().version()).unwrap();
        assert!(view.is_async());
        assert_eq!(sess.step_be(&view), session::BackendEvent::Async);
        assert_eq!(
            sess.exchange(),
            session::Exchange::Simple(session::SimpleState::Running)
        );
        assert_eq!(sess.tx_status(), backend::TransactionStatus::Idle);
    }

    // Even CommandComplete("BEGIN") must not change tx_status; only ReadyForQuery does.
    let begin_view = backend::BackendView::CommandComplete(command_tag::CommandTag::parse("BEGIN"));
    assert_eq!(
        sess.step_be(&begin_view),
        session::BackendEvent::CommandComplete {
            kind: command_tag::CommandKind::Begin,
            tx_status_before: backend::TransactionStatus::Idle,
        }
    );
    assert_eq!(sess.tx_status(), backend::TransactionStatus::Idle);

    // Distinct completion events emitted directly by Session::on_backend.
    assert_eq!(
        sess.step_be(&backend::BackendView::ParseComplete),
        session::BackendEvent::ParseComplete
    );
    assert_eq!(
        sess.step_be(&backend::BackendView::BindComplete),
        session::BackendEvent::BindComplete
    );
    assert_eq!(
        sess.step_be(&backend::BackendView::CloseComplete),
        session::BackendEvent::CloseComplete
    );
    assert_eq!(
        sess.step_be(&backend::BackendView::EmptyQueryResponse),
        session::BackendEvent::EmptyQueryResponse
    );

    let rfq = backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::InTransaction,
    };
    assert_eq!(
        sess.step_be(&rfq),
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::InTransaction,
            unit: session::UnitCompletion::Completed,
        }
    );
    assert_eq!(sess.exchange(), session::Exchange::Idle);
    assert_eq!(sess.tx_status(), backend::TransactionStatus::InTransaction);
}

#[test]
fn extended_pipeline_portal_suspended_and_ops() {
    let lim = limits::FrameLimits::default();
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    let s1 = wire::WireStr::new("s1").unwrap();
    let p1 = wire::WireStr::new("p1").unwrap();
    let sql = wire::WireStr::new("SELECT $1").unwrap();
    let oid_bytes = 23u32.to_be_bytes();
    let bind_payload = common::FrameBuilder::bind_payload("p1", "s1");

    let steps = [
        (
            frontend::FrontendView::Parse {
                statement: s1,
                sql,
                param_count: 1,
                raw_param_types: &oid_bytes,
            },
            session::ExtendedOp::Parse,
            session::SyncBoundary::NotSynced,
        ),
        (
            frontend::FrontendView::Bind {
                portal: p1,
                statement: s1,
                raw_payload: &bind_payload,
            },
            session::ExtendedOp::Bind,
            session::SyncBoundary::NotSynced,
        ),
        (
            frontend::FrontendView::Describe {
                kind: frontend::TargetKind::Portal,
                name: p1,
            },
            session::ExtendedOp::Describe,
            session::SyncBoundary::NotSynced,
        ),
        (
            frontend::FrontendView::Execute {
                portal: p1,
                max_rows: 10,
            },
            session::ExtendedOp::Execute,
            session::SyncBoundary::NotSynced,
        ),
        (
            frontend::FrontendView::Flush,
            session::ExtendedOp::Flush,
            session::SyncBoundary::NotSynced,
        ),
    ];

    for (msg, expected_op, expected_sync) in steps {
        assert_eq!(
            sess.step_fe(&msg),
            session::FrontendEvent::Extended {
                op: expected_op,
                synced: expected_sync,
            }
        );
    }

    match sess.exchange() {
        session::Exchange::Extended(p) => {
            assert_eq!(p.depth(), 5);
            assert_eq!(p.in_flight_syncs(), 0);
            assert_eq!(p.state(), session::PipelineState::Active);
        }
        other => panic!("expected Extended, got {other:?}"),
    }

    assert_eq!(
        sess.step_be(&backend::BackendView::PortalSuspended),
        session::BackendEvent::PortalSuspended
    );

    match sess.exchange() {
        session::Exchange::Extended(p) => {
            assert_eq!(p.state(), session::PipelineState::PortalSuspended);
        }
        other => panic!("expected Extended, got {other:?}"),
    }

    for msg in [
        frontend::FrontendView::Execute {
            portal: p1,
            max_rows: 10,
        },
        frontend::FrontendView::Close {
            kind: frontend::TargetKind::Portal,
            name: p1,
        },
        frontend::FrontendView::Sync,
    ] {
        sess.step_fe(&msg);
    }

    match sess.exchange() {
        session::Exchange::Extended(p) => {
            assert_eq!(p.depth(), 0);
            assert_eq!(p.in_flight_syncs(), 1);
            assert_eq!(p.state(), session::PipelineState::Active);
        }
        other => panic!("expected Extended, got {other:?}"),
    }

    assert_eq!(
        sess.step_be(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        }),
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
            unit: session::UnitCompletion::Completed,
        }
    );
    assert_eq!(sess.exchange(), session::Exchange::Idle);
}

#[test]
fn sync_cap_phase_guards_and_terminal_states() {
    let lim = common::make_limits(256, 2);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    assert_eq!(
        sess.on_backend(&backend::BackendView::PortalSuspended),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::PortalSuspended,
        })
    );
    assert_eq!(
        sess.on_backend(&backend::BackendView::CopyBothResponse(
            backend::CopyResponse::new(backend::CopyFormat::Binary, &[]).unwrap()
        )),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::CopyBothResponse,
        })
    );

    sess.step_fe(&frontend::FrontendView::Sync);
    sess.step_fe(&frontend::FrontendView::Sync);
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::PipelineTooDeep { depth: 3, limit: 2 })
    );

    // Terminate transitions the session to a terminal phase and rejects subsequent calls.
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Terminate)
            .unwrap(),
        session::SessionTransition::Terminated
    );
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Terminated,
            event: error::ProtocolEvent::Sync,
        })
    );
    assert_eq!(
        sess.on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Terminated,
            event: error::ProtocolEvent::ReadyForQuery,
        })
    );

    // Synthetic SyncFrame and TerminateFrame encode validly.
    assert_eq!(
        wire::Encode::encode_to_bytes(&frontend::SyncFrame, lim)
            .unwrap()
            .as_ref(),
        b"S\x00\x00\x00\x04"
    );
    assert_eq!(
        wire::Encode::encode_to_bytes(&frontend::TerminateFrame, lim)
            .unwrap()
            .as_ref(),
        b"X\x00\x00\x00\x04"
    );
}

#[test]
fn session_rejects_auth_messages() {
    let lim = limits::FrameLimits::default();
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Password { data: b"x" }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::Password,
        })
    );
    assert_eq!(
        sess.on_backend(&backend::BackendView::Authentication(
            backend::Authentication::Ok,
        )),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::Authentication,
        })
    );

    let bk = cancel::BackendKey {
        pid: cancel::BackendPid(1),
        secret: cancel::CancelKey::for_version(
            version::ProtocolVersion::V3_0,
            Bytes::from_static(&[1, 2, 3, 4]),
        )
        .unwrap(),
    };
    assert_eq!(
        sess.on_backend(&backend::BackendView::BackendKeyData(bk)),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::BackendKeyData,
        })
    );
}

#[test]
fn mixed_close_sync_then_query_fifo_order() {
    let lim = common::make_limits(256, 4);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    let empty = wire::WireStr::new("").unwrap();

    sess.step_fe(&frontend::FrontendView::Close {
        kind: frontend::TargetKind::Statement,
        name: empty,
    });
    sess.step_fe(&frontend::FrontendView::Sync);
    assert_eq!(sess.pending_ready_for_queries(), 1);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.depth() == 0 && p.in_flight_syncs() == 1
    ));

    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    assert_eq!(sess.pending_ready_for_queries(), 2);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.depth() == 0 && p.in_flight_syncs() == 1
    ));

    let event = sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::InTransaction,
    });
    assert_eq!(
        event,
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::InTransaction,
            unit: session::UnitCompletion::InProgress,
        }
    );
    assert_eq!(sess.tx_status(), backend::TransactionStatus::InTransaction);
    assert_eq!(sess.pending_ready_for_queries(), 1);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    let event = sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    });
    assert_eq!(
        event,
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
            unit: session::UnitCompletion::Completed,
        }
    );
    assert_eq!(sess.tx_status(), backend::TransactionStatus::Idle);
    assert_eq!(sess.pending_ready_for_queries(), 0);
    assert_eq!(sess.exchange(), session::Exchange::Idle);
}

#[test]
fn mixed_query_then_extended_pipeline_fifo_order() {
    let lim = common::make_limits(256, 4);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    let empty = wire::WireStr::new("").unwrap();
    let bind_payload = common::FrameBuilder::bind_payload("", "");

    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    sess.step_fe(&frontend::FrontendView::Parse {
        statement: empty,
        sql: empty,
        param_count: 0,
        raw_param_types: &[],
    });
    sess.step_fe(&frontend::FrontendView::Bind {
        portal: empty,
        statement: empty,
        raw_payload: &bind_payload,
    });
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 0,
    });
    assert_eq!(sess.pending_ready_for_queries(), 1);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    sess.step_fe(&frontend::FrontendView::Sync);
    assert_eq!(sess.pending_ready_for_queries(), 2);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    let event = sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::InTransaction,
    });
    assert_eq!(
        event,
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::InTransaction,
            unit: session::UnitCompletion::InProgress,
        }
    );
    assert_eq!(sess.tx_status(), backend::TransactionStatus::InTransaction);
    assert_eq!(sess.pending_ready_for_queries(), 1);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p)
            if p.depth() == 0 && p.in_flight_syncs() == 1 && p.state() == session::PipelineState::Active
    ));

    let event = sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    });
    assert_eq!(
        event,
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
            unit: session::UnitCompletion::Completed,
        }
    );
    assert_eq!(sess.tx_status(), backend::TransactionStatus::Idle);
    assert_eq!(sess.pending_ready_for_queries(), 0);
    assert_eq!(sess.exchange(), session::Exchange::Idle);
}

#[test]
fn query_pipelining_bounded_by_max_pipeline_depth() {
    let lim = common::make_limits(256, 2);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    let empty = wire::WireStr::new("").unwrap();

    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    assert_eq!(sess.pending_ready_for_queries(), 2);

    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::PipelineTooDeep { depth: 3, limit: 2 })
    );

    let event = sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    });
    assert_eq!(
        event,
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
            unit: session::UnitCompletion::InProgress,
        }
    );
    assert_eq!(sess.pending_ready_for_queries(), 1);

    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    assert_eq!(sess.pending_ready_for_queries(), 2);
}

#[test]
fn query_rejected_during_unsynced_copy_and_portal_suspended() {
    let lim = common::make_limits(256, 4);
    let fb = common::FrameBuilder::new(lim);
    let empty = wire::WireStr::new("").unwrap();
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    let copy_out = backend::BackendView::CopyOutResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[]).unwrap(),
    );
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "ERROR"), (b'C', "25P02"), (b'M', "failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();

    // Unsynced extended depth > 0.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 0,
    });
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedPipeline,
            event: error::ProtocolEvent::Query,
        })
    );

    // Extended CopyIn and CopyInAborted.
    sess.step_be(&copy_in);
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedCopyIn,
            event: error::ProtocolEvent::Query,
        })
    );
    sess.step_be(&err_view);
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedCopyInAborted,
            event: error::ProtocolEvent::Query,
        })
    );

    // CopyOut.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    sess.step_be(&copy_out);
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::SimpleCopyOut,
            event: error::ProtocolEvent::Query,
        })
    );

    // PortalSuspended (even with unsynced_depth == 0 after Sync).
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 1,
    });
    sess.step_fe(&frontend::FrontendView::Sync);
    sess.step_be(&backend::BackendView::PortalSuspended);
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Query { sql: empty }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::PortalSuspended,
            event: error::ProtocolEvent::Query,
        })
    );
}

#[test]
fn full_queued_cap_still_allows_unsynced_extended_until_sync() {
    let lim = common::make_limits(256, 2);
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    let empty = wire::WireStr::new("").unwrap();

    // Fill queued.len() to max_pipeline_depth.
    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    sess.step_fe(&frontend::FrontendView::Query { sql: empty });
    assert_eq!(sess.pending_ready_for_queries(), 2);

    // Unsynced extended messages are bounded independently by unsynced_depth.
    sess.step_fe(&frontend::FrontendView::Parse {
        statement: empty,
        sql: empty,
        param_count: 0,
        raw_param_types: &[],
    });
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 0,
    });
    assert_eq!(sess.pending_ready_for_queries(), 2);

    // A third unsynced message hits PipelineTooDeep.
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Flush),
        Err(error::WireError::PipelineTooDeep { depth: 3, limit: 2 })
    );

    // Sync also hits PipelineTooDeep because queued.len() is already at cap.
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::PipelineTooDeep { depth: 3, limit: 2 })
    );
}

#[test]
fn unsolicited_ready_for_query_returns_invalid_protocol_state() {
    let mut sess = common::TestSession::begin(
        limits::FrameLimits::default(),
        version::ProtocolVersion::V3_0,
        &[],
    );

    assert_eq!(
        sess.on_backend(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::Idle,
            event: error::ProtocolEvent::ReadyForQuery,
        })
    );
}

#[test]
fn function_call_response_and_ready_for_query_stay_synchronized() {
    let lim = limits::FrameLimits::default();
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    let fc_payload = [0, 0, 0, 1, 0, 0, 0, 0, 0, 0];
    let fc_frame =
        frame::RawFrame::from_payload(frontend::FE_FUNCTION_CALL, fc_payload, lim).unwrap();
    let fc_view = frontend::FrontendView::decode(&fc_frame).unwrap();
    assert_eq!(
        fc_view,
        frontend::FrontendView::FunctionCall {
            raw_payload: &fc_payload,
        }
    );
    assert_eq!(fc_view.tag(), frontend::FE_FUNCTION_CALL);

    assert_eq!(sess.step_fe(&fc_view), session::FrontendEvent::SimpleQuery);
    assert_eq!(sess.pending_ready_for_queries(), 1);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    let fcr_payload = [0, 0, 0, 4, 0, 0, 0, 42];
    let fcr_frame =
        frame::RawFrame::from_payload(backend::BE_FUNCTION_CALL_RESPONSE, fcr_payload, lim)
            .unwrap();
    let fcr_view =
        backend::BackendView::decode(&fcr_frame, version::ProtocolVersion::V3_0).unwrap();
    assert_eq!(
        fcr_view,
        backend::BackendView::Other {
            tag: backend::BE_FUNCTION_CALL_RESPONSE,
            payload: &fcr_payload,
        }
    );
    assert_eq!(sess.step_be(&fcr_view), session::BackendEvent::Progress);
    assert_eq!(sess.pending_ready_for_queries(), 1);

    assert_eq!(
        sess.step_be(&backend::BackendView::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
        }),
        session::BackendEvent::ReadyForQuery {
            status: backend::TransactionStatus::Idle,
            unit: session::UnitCompletion::Completed,
        }
    );
    assert_eq!(sess.pending_ready_for_queries(), 0);
    assert_eq!(sess.exchange(), session::Exchange::Idle);
}
