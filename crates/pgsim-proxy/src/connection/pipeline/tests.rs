use pgsim_core::{fault, observer, trace};
use pgwire_core::{backend, command_tag, frame, frontend, limits, sqlstate, wire};

use super::*;
use crate::test_support;

fn ready_pipeline(lim: limits::FrameLimits) -> ConnectionPipeline {
    test_support::ready_pipeline(lim)
}

fn limits_with_depth(depth: usize) -> limits::FrameLimits {
    test_support::limits_with_depth(depth)
}

fn raw_frame(tag: u8, payload: &[u8]) -> frame::RawFrame {
    test_support::raw_frame(tag, payload, limits::FrameLimits::default())
}

fn wstr(s: &str) -> wire::WireStr<'_> {
    wire::WireStr::new(s).unwrap()
}

fn send_fe(
    pipe: &mut ConnectionPipeline,
    view: &frontend::FrontendView<'_>,
) -> Option<(
    ExtendedBatchGrant,
    Option<trace::SqlFingerprint>,
    Option<fault::IsolationLevel>,
)> {
    let plan = pipe.plan_frontend(view);
    let summary = match &plan {
        FrontendPlan::Injectable(inj) => Some((
            inj.batch_grant(),
            inj.sql_fingerprint(),
            pipe.isolation_for_plan(inj),
        )),
        _ => None,
    };
    match plan {
        FrontendPlan::Terminated => {
            pipe.commit_terminate().unwrap();
        }
        FrontendPlan::ExtendedSync => {
            pipe.commit_extended_sync().unwrap();
        }
        FrontendPlan::PassThrough => {
            pipe.commit_passthrough(view).unwrap();
        }
        FrontendPlan::Injectable(inj) => {
            let ownership = inj.pass_through_ownership();
            pipe.commit_injectable(view, inj, ownership, WaitProbe::Disarmed)
                .unwrap();
        }
    }
    summary
}

#[test]
fn plan_frontend_does_not_mutate_until_commit() {
    let pipe = ready_pipeline(limits::FrameLimits::default());
    let view = frontend::FrontendView::Query {
        sql: wstr("BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1;"),
    };

    let plan = pipe.plan_frontend(&view);
    assert!(matches!(
        &plan,
        FrontendPlan::Injectable(inj)
            if pipe.isolation_for_plan(inj) == Some(fault::IsolationLevel::RepeatableRead)
    ));
    assert_eq!(pipe.units.len(), 0);
    assert_eq!(pipe.session.pending_ready_for_queries(), 0);
    assert_eq!(pipe.catalog.pending.len(), 0);

    // Dropping the plan leaves the pipeline untouched.
    drop(plan);
    assert_eq!(pipe.units.len(), 0);
    assert_eq!(pipe.session.pending_ready_for_queries(), 0);
    assert_eq!(pipe.catalog.pending.len(), 0);
}

#[test]
fn unified_catalog_tracks_fingerprints_and_isolation_effects_in_lockstep() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());
    let sql = "BEGIN ISOLATION LEVEL REPEATABLE READ";
    let fp = trace::SqlFingerprint::from_sql(sql);

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Parse {
            statement: wstr("s1"),
            sql: wstr(sql),
            param_count: 0,
            raw_param_types: &[],
        },
    );
    send_fe(
        &mut pipe,
        &frontend::FrontendView::Bind {
            portal: wstr("p1"),
            statement: wstr("s1"),
            raw_payload: &[],
        },
    );
    let exec_summary = send_fe(
        &mut pipe,
        &frontend::FrontendView::Execute {
            portal: wstr("p1"),
            max_rows: 0,
        },
    );
    assert_eq!(
        exec_summary,
        Some((ExtendedBatchGrant::NotHeld, Some(fp), None))
    );
    // Pipelined second Execute sees Held batch grant and previewed RepeatableRead isolation.
    let exec2_summary = send_fe(
        &mut pipe,
        &frontend::FrontendView::Execute {
            portal: wstr("p1"),
            max_rows: 0,
        },
    );
    assert_eq!(
        exec2_summary,
        Some((
            ExtendedBatchGrant::Held,
            Some(fp),
            Some(fault::IsolationLevel::RepeatableRead),
        ))
    );
    send_fe(&mut pipe, &frontend::FrontendView::Sync);

    let _ = pipe
        .on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_BIND_COMPLETE, b""))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"BEGIN\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"BEGIN\0"))
        .unwrap();
    assert_eq!(
        pipe.isolation.effective(),
        Some(fault::IsolationLevel::RepeatableRead)
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"T"))
        .unwrap();

    // Closing statement preserves already-bound portal, closing portal clears it.
    send_fe(
        &mut pipe,
        &frontend::FrontendView::Close {
            kind: frontend::TargetKind::Statement,
            name: wstr("s1"),
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_CLOSE_COMPLETE, b""))
        .unwrap();
    assert!(pipe.catalog.portals.get("p1").is_some());

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Close {
            kind: frontend::TargetKind::Portal,
            name: wstr("p1"),
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_CLOSE_COMPLETE, b""))
        .unwrap();
    assert!(pipe.catalog.portals.get("p1").is_none());
}

#[test]
fn rejected_parse_preserves_confirmed_entry_and_fifo_eviction_holds() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());
    let fp1 = trace::SqlFingerprint::from_sql("SELECT 1");

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Parse {
            statement: wstr("s1"),
            sql: wstr("SELECT 1"),
            param_count: 0,
            raw_param_types: &[],
        },
    );
    send_fe(&mut pipe, &frontend::FrontendView::Sync);
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap();
    assert_eq!(
        pipe.catalog.statements.get("s1").map(|m| m.fingerprint),
        Some(fp1)
    );

    // Failed duplicate Parse leaves s1 intact.
    send_fe(
        &mut pipe,
        &frontend::FrontendView::Parse {
            statement: wstr("s1"),
            sql: wstr("SELECT 2"),
            param_count: 0,
            raw_param_types: &[],
        },
    );
    send_fe(&mut pipe, &frontend::FrontendView::Sync);
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_ERROR_RESPONSE, b"\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap();
    assert_eq!(
        pipe.catalog.statements.get("s1").map(|m| m.fingerprint),
        Some(fp1)
    );

    // Fill catalog past MAX_TRACKED_STATEMENTS (with Sync to respect max_pipeline_depth)
    // and confirm FIFO eviction.
    for i in 0..=catalog::MAX_TRACKED_STATEMENTS {
        let name = format!("k{i}");
        let sql = format!("SELECT {i}");
        send_fe(
            &mut pipe,
            &frontend::FrontendView::Parse {
                statement: wstr(&name),
                sql: wstr(&sql),
                param_count: 0,
                raw_param_types: &[],
            },
        );
        send_fe(&mut pipe, &frontend::FrontendView::Sync);
        let _ = pipe
            .on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""))
            .unwrap();
        let _ = pipe
            .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
            .unwrap();
    }
    assert_eq!(
        pipe.catalog.statements.len(),
        catalog::MAX_TRACKED_STATEMENTS
    );
    assert!(pipe.catalog.statements.get("k0").is_none());
    assert!(pipe.catalog.statements.get("k1").is_some());
}

#[test]
fn preserved_frontend_checks_depth_before_mutation() {
    let mut pipe = ready_pipeline(limits_with_depth(2));
    let parse_v1 = frontend::FrontendView::Parse {
        statement: wstr("s1"),
        sql: wstr("SELECT 100"),
        param_count: 0,
        raw_param_types: &[],
    };
    let parse_other = frontend::FrontendView::Parse {
        statement: wstr("s2"),
        sql: wstr("SELECT 200"),
        param_count: 0,
        raw_param_types: &[],
    };
    let close_s1 = frontend::FrontendView::Close {
        kind: frontend::TargetKind::Statement,
        name: wstr("s1"),
    };

    assert_eq!(
        pipe.commit_preserved_frontend(&parse_v1).unwrap(),
        PreservedApplyOutcome::Applied
    );
    assert_eq!(
        pipe.commit_preserved_frontend(&parse_other).unwrap(),
        PreservedApplyOutcome::Applied
    );
    assert_eq!(
        pipe.commit_preserved_frontend(&close_s1).unwrap(),
        PreservedApplyOutcome::NeedsSync
    );
    assert_eq!(pipe.catalog.pending.len(), 2);

    pipe.commit_internal_sync().unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""))
        .unwrap();
    match pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap()
    {
        BackendOutcome::Continue {
            drain: DrainSignal::InternalSyncDrained,
            emit: FrameEmit::None,
            ..
        } => {}
        _ => panic!("expected Continue with InternalSyncDrained"),
    }
    assert_eq!(
        pipe.catalog.statements.get("s1").map(|m| m.fingerprint),
        Some(trace::SqlFingerprint::from_sql("SELECT 100"))
    );
}

#[test]
fn commit_boundary_carries_fingerprint_and_swallows_injected_flush_rfq() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());
    let sql = "INSERT INTO items VALUES (1)";
    let fp = trace::SqlFingerprint::from_sql(sql);

    send_fe(&mut pipe, &frontend::FrontendView::Query { sql: wstr(sql) });
    assert!(matches!(
        pipe.on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"INSERT 0 1\0"))
            .unwrap(),
        BackendOutcome::Continue {
            emit: FrameEmit::None,
            ..
        }
    ));

    match pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap()
    {
        BackendOutcome::CommitSite(event) => {
            assert_eq!(event.site().kind, fault::SiteKind::AutocommitDml);
            assert_eq!(event.site().sql_fingerprint, Some(fp));
            // CommandComplete + forwarded ReadyForQuery.
            assert_eq!(event.pass_through_frames().len(), 2);
            assert!(matches!(
                event.disposition(),
                UnitDisposition::BrokerGranted(_)
            ));
        }
        _ => panic!("expected CommitSite"),
    }

    // Injected query in Swallow mode suppresses RFQ and sets InjectedSwallowed.
    pipe.commit_injected_query(
        wstr(fault::RAISE_DEADLOCK_DETECTED_SQL),
        StepOwnership::BrokerGranted,
        RfqDisposition::Swallow,
        WaitProbe::Disarmed,
    )
    .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_ERROR_RESPONSE, b"C40P01\0\0"))
        .unwrap();
    match pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap()
    {
        BackendOutcome::Continue {
            emit: FrameEmit::None,
            drain: DrainSignal::InjectedSwallowed,
            disposition: Some(UnitDisposition::BrokerGranted(completion)),
        } => {
            assert!(
                completion
                    .wire_signals
                    .sqlstates()
                    .contains(&sqlstate::SqlState::DEADLOCK_DETECTED)
            );
        }
        _ => panic!("expected swallowed injected Continue"),
    }
}

#[test]
fn drain_wire_signals_and_internal_sync_absorb_unsynced_execute() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());
    send_fe(
        &mut pipe,
        &frontend::FrontendView::Execute {
            portal: wstr(""),
            max_rows: 0,
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"UPDATE 1\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_ERROR_RESPONSE, b"C55P03\0\0"))
        .unwrap();

    pipe.commit_internal_sync().unwrap();
    let drained = pipe.drain_wire_signals();
    assert_eq!(drained.len(), 1);
    assert!(
        drained[0]
            .commands()
            .contains(&observer::CommandBucket::from_command_kind(
                command_tag::CommandKind::Update { rows: 1 }
            ))
    );
    assert!(
        drained[0]
            .sqlstates()
            .contains(&sqlstate::SqlState::LOCK_NOT_AVAILABLE)
    );
    assert_eq!(drained[0].tx_from(), drained[0].tx_to());
}

#[test]
fn commit_site_preserves_tx_level_isolation_override() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Query {
            sql: wstr("BEGIN ISOLATION LEVEL SERIALIZABLE"),
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"BEGIN\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"T"))
        .unwrap();

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Query {
            sql: wstr("COMMIT"),
        },
    );
    assert!(matches!(
        pipe.on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"COMMIT\0"))
            .unwrap(),
        BackendOutcome::Continue {
            emit: FrameEmit::None,
            ..
        }
    ));

    match pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap()
    {
        BackendOutcome::CommitSite(event) => {
            assert_eq!(event.site().kind, fault::SiteKind::CommitBoundary);
            assert_eq!(
                event.site().isolation,
                Some(fault::IsolationLevel::Serializable)
            );
        }
        _ => panic!("expected CommitSite with Serializable isolation"),
    }
}

#[test]
fn rollback_to_savepoint_and_and_chain_do_not_misbuffer_subsequent_dml() {
    let mut pipe = ready_pipeline(limits::FrameLimits::default());

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Query {
            sql: wstr("BEGIN; SAVEPOINT sp; ROLLBACK TO SAVEPOINT sp; INSERT INTO t VALUES (1);"),
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"BEGIN\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"SAVEPOINT\0"))
        .unwrap();
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"ROLLBACK\0"))
        .unwrap();

    match pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"INSERT 0 1\0"))
        .unwrap()
    {
        BackendOutcome::Continue {
            emit: FrameEmit::Current,
            ..
        } => {}
        _ => panic!("DML after ROLLBACK TO SAVEPOINT must stream as Current"),
    }

    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"T"))
        .unwrap();

    send_fe(
        &mut pipe,
        &frontend::FrontendView::Query {
            sql: wstr("ROLLBACK AND CHAIN; INSERT INTO t VALUES (2);"),
        },
    );
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"ROLLBACK\0"))
        .unwrap();
    match pipe
        .on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"INSERT 0 1\0"))
        .unwrap()
    {
        BackendOutcome::Continue {
            emit: FrameEmit::Current,
            ..
        } => {}
        _ => panic!("DML after ROLLBACK AND CHAIN must stream as Current"),
    }
    let _ = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"T"))
        .unwrap();
}

#[test]
fn bolero_pipeline_arbitrary_interleaved_frames_preserve_invariants() {
    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .for_each(|bytes| {
            let mut pipe = ready_pipeline(limits_with_depth(4));
            let s1 = "s1";
            let p1 = "p1";

            for &b in bytes.iter().take(64) {
                if (b & 1) == 0 {
                    let view = match (b >> 1) % 11 {
                        0 => frontend::FrontendView::Query {
                            sql: wstr("SELECT 1"),
                        },
                        1 => frontend::FrontendView::Parse {
                            statement: wstr(s1),
                            sql: wstr("BEGIN ISOLATION LEVEL SERIALIZABLE"),
                            param_count: 0,
                            raw_param_types: &[],
                        },
                        2 => frontend::FrontendView::Bind {
                            portal: wstr(p1),
                            statement: wstr(s1),
                            raw_payload: &[],
                        },
                        3 => frontend::FrontendView::Describe {
                            kind: frontend::TargetKind::Statement,
                            name: wstr(s1),
                        },
                        4 => frontend::FrontendView::Execute {
                            portal: wstr(p1),
                            max_rows: 0,
                        },
                        5 => frontend::FrontendView::Close {
                            kind: frontend::TargetKind::Portal,
                            name: wstr(p1),
                        },
                        6 => frontend::FrontendView::Flush,
                        7 => frontend::FrontendView::Sync,
                        8 => frontend::FrontendView::CopyData { data: b"1\n" },
                        9 => frontend::FrontendView::CopyDone,
                        _ => frontend::FrontendView::CopyFail {
                            message: wstr("abort"),
                        },
                    };
                    let plan = pipe.plan_frontend(&view);
                    match plan {
                        FrontendPlan::Terminated => {
                            let _ = pipe.commit_terminate();
                        }
                        FrontendPlan::ExtendedSync => {
                            let _ = pipe.commit_extended_sync();
                        }
                        FrontendPlan::PassThrough => {
                            let _ = pipe.commit_passthrough(&view);
                        }
                        FrontendPlan::Injectable(inj) => {
                            let ownership = inj.pass_through_ownership();
                            let _ =
                                pipe.commit_injectable(&view, inj, ownership, WaitProbe::Disarmed);
                        }
                    }
                } else {
                    let raw = match (b >> 1) % 9 {
                        0 => raw_frame(backend::BE_PARSE_COMPLETE, b""),
                        1 => raw_frame(backend::BE_BIND_COMPLETE, b""),
                        2 => raw_frame(backend::BE_CLOSE_COMPLETE, b""),
                        3 => raw_frame(backend::BE_COMMAND_COMPLETE, b"SELECT 1\0"),
                        4 => raw_frame(backend::BE_EMPTY_QUERY_RESPONSE, b""),
                        5 => raw_frame(backend::BE_PORTAL_SUSPENDED, b""),
                        6 => raw_frame(backend::BE_ERROR_RESPONSE, b"C40P01\0\0"),
                        7 => raw_frame(backend::BE_READY_FOR_QUERY, b"I"),
                        _ => raw_frame(backend::BE_READY_FOR_QUERY, b"T"),
                    };
                    let _ = pipe.on_backend(&raw);
                }

                pipe.assert_invariants();
            }
        });
}

#[test]
fn extended_batch_error_attributes_failing_statement_fingerprint() {
    use pgsim_core::trace;

    let mut pipe = ready_pipeline(limits_with_depth(8));
    let sql1 = "SELECT 1";
    let sql2 = "SELECT 2";
    let fp1 = trace::SqlFingerprint::from_sql(sql1);
    let fp2 = trace::SqlFingerprint::from_sql(sql2);

    // Parse & Bind s1 (known fp1) and s2 (known fp2).
    for (stmt, portal, sql) in [("s1", "p1", sql1), ("s2", "p2", sql2)] {
        let parse = frontend::FrontendView::Parse {
            statement: wstr(stmt),
            sql: wstr(sql),
            param_count: 0,
            raw_param_types: &[],
        };
        let _ = pipe.commit_passthrough(&parse);
        let _ = pipe.on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""));

        let bind = frontend::FrontendView::Bind {
            portal: wstr(portal),
            statement: wstr(stmt),
            raw_payload: &[],
        };
        let _ = pipe.commit_passthrough(&bind);
        let _ = pipe.on_backend(&raw_frame(backend::BE_BIND_COMPLETE, b""));
    }

    // Execute p1 (BrokerGranted), Execute p2 (same unsynced batch), Sync.
    let exec1 = frontend::FrontendView::Execute {
        portal: wstr("p1"),
        max_rows: 0,
    };
    let FrontendPlan::Injectable(plan1) = pipe.plan_frontend(&exec1) else {
        panic!("expected injectable Execute plan");
    };
    let _ = pipe.commit_injectable(
        &exec1,
        plan1,
        StepOwnership::BrokerGranted,
        WaitProbe::Disarmed,
    );
    let exec2 = frontend::FrontendView::Execute {
        portal: wstr("p2"),
        max_rows: 0,
    };
    let FrontendPlan::Injectable(plan2) = pipe.plan_frontend(&exec2) else {
        panic!("expected injectable Execute plan");
    };
    let _ = pipe.commit_injectable(&exec2, plan2, StepOwnership::Ungranted, WaitProbe::Disarmed);
    let _ = pipe.commit_extended_sync();

    // Statement 1 succeeds, statement 2 fails.
    let _ = pipe.on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"SELECT 1\0"));
    let _ = pipe.on_backend(&raw_frame(backend::BE_ERROR_RESPONSE, b"C40P01\0\0"));
    let out = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap();

    match out {
        BackendOutcome::Continue {
            disposition: Some(UnitDisposition::BrokerGranted(completion)),
            ..
        } => {
            assert_eq!(completion.sql_fingerprint, Some(fp2));
            assert_ne!(Some(fp1), Some(fp2));
        }
        _ => panic!("expected BrokerGranted completion"),
    }
}

#[test]
fn extended_batch_error_clears_fingerprint_when_failing_statement_has_none() {
    use pgsim_core::trace;

    let mut pipe = ready_pipeline(limits_with_depth(8));
    let fp1 = trace::SqlFingerprint::from_sql("SELECT 1");

    let parse1 = frontend::FrontendView::Parse {
        statement: wstr("s1"),
        sql: wstr("SELECT 1"),
        param_count: 0,
        raw_param_types: &[],
    };
    let _ = pipe.commit_passthrough(&parse1);
    let _ = pipe.on_backend(&raw_frame(backend::BE_PARSE_COMPLETE, b""));

    let bind1 = frontend::FrontendView::Bind {
        portal: wstr("p1"),
        statement: wstr("s1"),
        raw_payload: &[],
    };
    let _ = pipe.commit_passthrough(&bind1);
    let _ = pipe.on_backend(&raw_frame(backend::BE_BIND_COMPLETE, b""));

    // Execute p1 (known fp1), then Execute unknown portal (no cached fp), then Sync.
    let exec1 = frontend::FrontendView::Execute {
        portal: wstr("p1"),
        max_rows: 0,
    };
    let FrontendPlan::Injectable(plan1) = pipe.plan_frontend(&exec1) else {
        panic!("expected injectable Execute plan");
    };
    let _ = pipe.commit_injectable(
        &exec1,
        plan1,
        StepOwnership::BrokerGranted,
        WaitProbe::Disarmed,
    );
    let exec2 = frontend::FrontendView::Execute {
        portal: wstr("missing"),
        max_rows: 0,
    };
    let FrontendPlan::Injectable(plan2) = pipe.plan_frontend(&exec2) else {
        panic!("expected injectable Execute plan");
    };
    let _ = pipe.commit_injectable(&exec2, plan2, StepOwnership::Ungranted, WaitProbe::Disarmed);
    let _ = pipe.commit_extended_sync();

    let _ = pipe.on_backend(&raw_frame(backend::BE_COMMAND_COMPLETE, b"SELECT 1\0"));
    let _ = pipe.on_backend(&raw_frame(backend::BE_ERROR_RESPONSE, b"C34000\0\0"));
    let out = pipe
        .on_backend(&raw_frame(backend::BE_READY_FOR_QUERY, b"I"))
        .unwrap();

    match out {
        BackendOutcome::Continue {
            disposition: Some(UnitDisposition::BrokerGranted(completion)),
            ..
        } => {
            assert_eq!(completion.sql_fingerprint, None);
            assert_ne!(completion.sql_fingerprint, Some(fp1));
        }
        _ => panic!("expected BrokerGranted completion"),
    }
}

#[test]
fn push_pending_rejects_overflow_instead_of_evicting() {
    let mut catalog = catalog::PreparedCatalog::new();

    for _ in 0..4096 {
        catalog
            .push_pending(catalog::PendingOp::SyncBoundary)
            .unwrap();
    }

    let err = catalog
        .push_pending(catalog::PendingOp::SyncBoundary)
        .unwrap_err();
    assert!(
        matches!(
            err,
            error::ProxyError::Wire(pgwire_core::error::WireError::PipelineTooDeep {
                depth: 4097,
                limit: 4096,
            })
        ),
        "unexpected error: {err:?}"
    );
    assert_eq!(catalog.pending.len(), 4096);
}
