use pgwire_core::{backend, error, frontend, limits, session, sqlstate, version, wire};

use crate::common;

#[test]
fn copy_in_copy_out_restore_enclosing_phase_and_copy_both() {
    let lim = limits::FrameLimits::default();
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);

    // CopyIn inside SimpleQuery.
    let q = frontend::FrontendView::Query {
        sql: wire::WireStr::new("COPY t FROM STDIN").unwrap(),
    };
    sess.step_fe(&q);
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    assert_eq!(sess.step_be(&copy_in), session::BackendEvent::CopyInStarted);
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::CopyIn)
    );
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyData { data: b"1\ta\n" }),
        session::FrontendEvent::CopyData
    );
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyDone),
        session::FrontendEvent::CopyEnded
    );
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );
    sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    });
    assert_eq!(sess.exchange(), session::Exchange::Idle);

    // CopyOut inside ExtendedPipeline.
    let exec = frontend::FrontendView::Execute {
        portal: wire::WireStr::new("").unwrap(),
        max_rows: 0,
    };
    sess.step_fe(&exec);
    sess.step_fe(&frontend::FrontendView::Sync);
    let copy_out = backend::BackendView::CopyOutResponse(
        backend::CopyResponse::new(backend::CopyFormat::Binary, &[0, 1, 0, 0]).unwrap(),
    );
    assert_eq!(
        sess.step_be(&copy_out),
        session::BackendEvent::CopyOutStarted
    );
    sess.step_be(&backend::BackendView::CopyData { data: b"row" });
    sess.step_be(&backend::BackendView::CopyDone);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::Active
    ));
    sess.step_be(&backend::BackendView::ReadyForQuery {
        status: backend::TransactionStatus::Idle,
    });

    // CopyBoth transitions Session into BypassCopyBoth and rejects subsequent calls.
    let repl = frontend::FrontendView::Query {
        sql: wire::WireStr::new("START_REPLICATION").unwrap(),
    };
    sess.step_fe(&repl);
    let copy_both = backend::BackendView::CopyBothResponse(
        backend::CopyResponse::new(backend::CopyFormat::Binary, &[]).unwrap(),
    );
    assert_eq!(
        sess.on_backend(&copy_both).unwrap(),
        session::SessionTransition::BypassCopyBoth
    );
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::BypassCopyBoth,
            event: error::ProtocolEvent::Sync,
        })
    );
}

#[test]
fn simple_copy_fail_and_copy_out_error() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);

    // Simple CopyIn ended with CopyFail.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Query {
        sql: wire::WireStr::new("COPY t FROM STDIN").unwrap(),
    });
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    sess.step_be(&copy_in);
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyFail {
            message: wire::WireStr::new("abort").unwrap(),
        }),
        session::FrontendEvent::CopyEnded
    );
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );

    // Simple CopyOut + ErrorResponse in SimpleQuery.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Query {
        sql: wire::WireStr::new("COPY t TO STDOUT").unwrap(),
    });
    let copy_out = backend::BackendView::CopyOutResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[]).unwrap(),
    );
    assert_eq!(
        sess.step_be(&copy_out),
        session::BackendEvent::CopyOutStarted
    );
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::CopyOut)
    );
    sess.step_be(&backend::BackendView::CopyDone);
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "ERROR"), (b'C', "25P02"), (b'M', "failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();
    assert_eq!(
        sess.step_be(&err_view),
        session::BackendEvent::Error {
            sqlstate: Some(sqlstate::SqlState::IN_FAILED_SQL_TRANSACTION),
        }
    );
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );
}

#[test]
fn extended_copy_in_error_recovery_and_copy_both() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "ERROR"), (b'C', "25P02"), (b'M', "failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();

    // Extended CopyIn + ErrorResponse: stray Sync rejected before ErrorResponse, allowed after.
    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: wire::WireStr::new("").unwrap(),
        max_rows: 0,
    });
    sess.step_be(&copy_in);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::CopyIn
    ));
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedCopyIn,
            event: error::ProtocolEvent::Sync,
        })
    );

    sess.step_be(&err_view);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::CopyInAborted
    ));
    // Concurrent in-flight CopyData remains valid after ErrorResponse.
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyData { data: b"row\n" }),
        session::FrontendEvent::CopyData
    );
    // Direct Sync transitions out of aborted ExtendedCopyIn.
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::Sync),
        session::FrontendEvent::Extended {
            op: session::ExtendedOp::Sync,
            synced: session::SyncBoundary::Synced,
        }
    );
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p)
            if p.state() == session::PipelineState::Active && p.in_flight_syncs() == 1
    ));

    // ErrorResponse in ExtendedPipeline.
    assert_eq!(
        sess.step_be(&err_view),
        session::BackendEvent::Error {
            sqlstate: Some(sqlstate::SqlState::IN_FAILED_SQL_TRANSACTION),
        }
    );
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::Active
    ));

    // Extended CopyBothResponse transitions Session into BypassCopyBoth.
    let copy_both = backend::BackendView::CopyBothResponse(
        backend::CopyResponse::new(backend::CopyFormat::Binary, &[]).unwrap(),
    );
    assert_eq!(
        sess.on_backend(&copy_both).unwrap(),
        session::SessionTransition::BypassCopyBoth
    );
}

#[test]
fn extended_copy_out_error_without_copy_done_allows_sync() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let empty = wire::WireStr::new("").unwrap();
    let copy_out = backend::BackendView::CopyOutResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[]).unwrap(),
    );
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "ERROR"), (b'C', "22P02"), (b'M', "copy out failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();

    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 0,
    });
    sess.step_be(&copy_out);
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::CopyOut
    ));

    // PostgreSQL omits CopyDone on mid-COPY TO STDOUT errors and awaits Sync.
    assert_eq!(
        sess.step_be(&err_view),
        session::BackendEvent::Error {
            sqlstate: Some(sqlstate::SqlState::from_bytes(b"22P02").unwrap()),
        }
    );
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p) if p.state() == session::PipelineState::Active
    ));

    assert_eq!(
        sess.step_fe(&frontend::FrontendView::Sync),
        session::FrontendEvent::Extended {
            op: session::ExtendedOp::Sync,
            synced: session::SyncBoundary::Synced,
        }
    );
    assert!(matches!(
        sess.exchange(),
        session::Exchange::Extended(p)
            if p.state() == session::PipelineState::Active && p.in_flight_syncs() == 1
    ));
}

#[test]
fn simple_copy_in_error_keeps_copy_controls_and_rejects_sync_and_execute() {
    let lim = limits::FrameLimits::default();
    let fb = common::FrameBuilder::new(lim);
    let empty = wire::WireStr::new("").unwrap();
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    let err_raw = fb.error(
        backend::BE_ERROR_RESPONSE,
        &[(b'S', "ERROR"), (b'C', "25P02"), (b'M', "failed")],
    );
    let err_view = backend::BackendView::decode(&err_raw, version::ProtocolVersion::V3_0).unwrap();

    let mut sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    sess.step_fe(&frontend::FrontendView::Query {
        sql: wire::WireStr::new("COPY t FROM STDIN").unwrap(),
    });
    sess.step_be(&copy_in);
    // Pipelined Execute is rejected during Simple(CopyIn).
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Execute {
            portal: empty,
            max_rows: 0,
        }),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::SimpleCopyIn,
            event: error::ProtocolEvent::Execute,
        })
    );
    sess.step_be(&err_view);
    // Sync remains rejected in Simple(CopyIn) even after ErrorResponse.
    assert_eq!(
        sess.on_frontend(&frontend::FrontendView::Sync),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::SimpleCopyIn,
            event: error::ProtocolEvent::Sync,
        })
    );
    // CopyData and CopyDone remain valid.
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyData { data: b"1\n" }),
        session::FrontendEvent::CopyData
    );
    assert_eq!(
        sess.step_fe(&frontend::FrontendView::CopyDone),
        session::FrontendEvent::CopyEnded
    );
    assert_eq!(
        sess.exchange(),
        session::Exchange::Simple(session::SimpleState::Running)
    );
}

#[test]
fn extended_message_during_copy_at_max_depth_returns_invalid_protocol_state() {
    let lim = common::make_limits(256, 1);
    let empty = wire::WireStr::new("").unwrap();
    let execute = frontend::FrontendView::Execute {
        portal: empty,
        max_rows: 0,
    };

    // Extended(CopyIn) at unsynced depth == max_pipeline_depth (1).
    let mut copy_in_sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    copy_in_sess.step_fe(&execute);
    assert_eq!(copy_in_sess.unsynced_depth(), 1);
    let copy_in = backend::BackendView::CopyInResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[0, 0]).unwrap(),
    );
    copy_in_sess.step_be(&copy_in);
    assert_eq!(
        copy_in_sess.on_frontend(&execute),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedCopyIn,
            event: error::ProtocolEvent::Execute,
        })
    );

    // Extended(CopyOut) at unsynced depth == max_pipeline_depth (1).
    let mut copy_out_sess = common::TestSession::begin(lim, version::ProtocolVersion::V3_0, &[]);
    copy_out_sess.step_fe(&execute);
    assert_eq!(copy_out_sess.unsynced_depth(), 1);
    let copy_out = backend::BackendView::CopyOutResponse(
        backend::CopyResponse::new(backend::CopyFormat::Text, &[]).unwrap(),
    );
    copy_out_sess.step_be(&copy_out);
    assert_eq!(
        copy_out_sess.on_frontend(&execute),
        Err(error::WireError::InvalidProtocolState {
            phase: error::ProtocolPhase::ExtendedCopyOut,
            event: error::ProtocolEvent::Execute,
        })
    );
}
