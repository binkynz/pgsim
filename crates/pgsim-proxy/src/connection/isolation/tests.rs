use pgsim_core::fault;
use pgwire_core::{backend, command_tag};

use super::TxIsolationState;
use crate::connection::sql_scan;

fn apply_sql_cmd(state: &mut TxIsolationState, sql: &str, tags: &[command_tag::CommandKind]) {
    let scanned = sql_scan::scan_sql(sql);
    let total = scanned.statements.len();
    for (idx, (stmt, &tag)) in scanned.statements.iter().zip(tags.iter()).enumerate() {
        let multi = idx + 1 < total;
        state.apply_command_complete(tag, stmt, multi);
    }
}

#[test]
fn begin_set_rollback_and_commit_semantics() {
    let mut state = TxIsolationState::new();

    apply_sql_cmd(
        &mut state,
        "BEGIN; SET default_transaction_isolation = 'serializable'; ROLLBACK;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Rollback,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), None);

    // Reverse downgrade rolled back inside a Serializable session must restore Serializable.
    apply_sql_cmd(
        &mut state,
        "SET default_transaction_isolation = 'serializable';",
        &[command_tag::CommandKind::Other],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));

    apply_sql_cmd(
        &mut state,
        "BEGIN; RESET ALL; ROLLBACK;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Rollback,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));

    // COMMIT on an aborted transaction returns ROLLBACK tag and reverts GUC.
    apply_sql_cmd(&mut state, "BEGIN;", &[command_tag::CommandKind::Begin]);
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    apply_sql_cmd(
        &mut state,
        "SET default_transaction_isolation = 'read committed';",
        &[command_tag::CommandKind::Other],
    );
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    apply_sql_cmd(&mut state, "COMMIT;", &[command_tag::CommandKind::Rollback]);
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));
}

#[test]
fn savepoint_rollback_and_prepare_transaction_preserve_expected_state() {
    let mut state = TxIsolationState::new();

    apply_sql_cmd(
        &mut state,
        "BEGIN; SET default_transaction_isolation = 'repeatable read'; SAVEPOINT sp; ROLLBACK TO SAVEPOINT sp; COMMIT;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Savepoint,
            command_tag::CommandKind::Rollback,
            command_tag::CommandKind::Commit,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(
        state.effective(),
        Some(fault::IsolationLevel::RepeatableRead)
    );

    // Implicit multi-statement simple query started while idle reverts on error.
    let scanned =
        sql_scan::scan_sql("SET default_transaction_isolation = 'serializable'; SELECT 1/0;");
    state.apply_command_complete(
        command_tag::CommandKind::Other,
        &scanned.statements[0],
        true,
    );
    state.on_simple_query_error();
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(
        state.effective(),
        Some(fault::IsolationLevel::RepeatableRead)
    );

    // PREPARE TRANSACTION commits session-level SET changes.
    apply_sql_cmd(
        &mut state,
        "BEGIN; SET default_transaction_isolation = 'serializable'; PREPARE TRANSACTION 'gid';",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::PrepareTransaction,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));
}

#[test]
fn commit_and_chain_preserves_tx_isolation_and_commits_session_changes() {
    let mut state = TxIsolationState::new();

    apply_sql_cmd(
        &mut state,
        "BEGIN ISOLATION LEVEL SERIALIZABLE; SET default_transaction_isolation = 'repeatable read'; COMMIT AND CHAIN; SELECT 1;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Commit,
            command_tag::CommandKind::Select { rows: 1 },
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));

    apply_sql_cmd(
        &mut state,
        "ROLLBACK;",
        &[command_tag::CommandKind::Rollback],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(
        state.effective(),
        Some(fault::IsolationLevel::RepeatableRead)
    );
}

#[test]
fn rollback_to_savepoint_restores_tx_and_session_isolation_snapshots() {
    let mut state = TxIsolationState::new();

    apply_sql_cmd(
        &mut state,
        "BEGIN; SAVEPOINT s1; SET LOCAL transaction_isolation = 'serializable'; ROLLBACK TO SAVEPOINT s1; SELECT 1;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Savepoint,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Rollback,
            command_tag::CommandKind::Select { rows: 1 },
        ],
    );
    assert_eq!(state.effective(), None);

    // Nested savepoints unwind past inner savepoint and keep outer savepoint active.
    apply_sql_cmd(
        &mut state,
        "SET default_transaction_isolation = 'repeatable read'; SAVEPOINT s2; SET default_transaction_isolation = 'serializable'; ROLLBACK TO SAVEPOINT s1; COMMIT;",
        &[
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Savepoint,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Rollback,
            command_tag::CommandKind::Commit,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), None);

    // RELEASE discards inner savepoint snapshots while retaining mutations.
    apply_sql_cmd(
        &mut state,
        "BEGIN; SAVEPOINT sp; SET default_transaction_isolation = 'serializable'; RELEASE SAVEPOINT sp; COMMIT;",
        &[
            command_tag::CommandKind::Begin,
            command_tag::CommandKind::Savepoint,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Other,
            command_tag::CommandKind::Commit,
        ],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));
}

#[test]
fn mid_tx_default_isolation_change_does_not_affect_active_or_chained_tx() {
    let mut state = TxIsolationState::new();

    apply_sql_cmd(&mut state, "BEGIN;", &[command_tag::CommandKind::Begin]);
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    assert_eq!(state.effective(), None);

    apply_sql_cmd(
        &mut state,
        "SET default_transaction_isolation = 'serializable';",
        &[command_tag::CommandKind::Other],
    );
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    assert_eq!(state.effective(), None);

    // Chained transaction keeps the prior transaction's inherited isolation, not the new default.
    apply_sql_cmd(
        &mut state,
        "COMMIT AND CHAIN;",
        &[command_tag::CommandKind::Commit],
    );
    state.on_ready_for_query(backend::TransactionStatus::InTransaction);
    assert_eq!(state.effective(), None);

    // Ending the chained transaction reveals the committed session default.
    apply_sql_cmd(
        &mut state,
        "ROLLBACK;",
        &[command_tag::CommandKind::Rollback],
    );
    state.on_ready_for_query(backend::TransactionStatus::Idle);
    assert_eq!(state.effective(), Some(fault::IsolationLevel::Serializable));
}

#[test]
fn bolero_isolation_state_bounds_savepoint_stack_and_never_panics() {
    let stmts = [
        ("BEGIN", command_tag::CommandKind::Begin),
        (
            "BEGIN ISOLATION LEVEL SERIALIZABLE",
            command_tag::CommandKind::Begin,
        ),
        (
            "BEGIN ISOLATION LEVEL REPEATABLE READ",
            command_tag::CommandKind::Begin,
        ),
        (
            "SET LOCAL transaction_isolation = 'serializable'",
            command_tag::CommandKind::Other,
        ),
        (
            "SET default_transaction_isolation = 'repeatable read'",
            command_tag::CommandKind::Other,
        ),
        (
            "RESET transaction_isolation",
            command_tag::CommandKind::Other,
        ),
        (
            "RESET default_transaction_isolation",
            command_tag::CommandKind::Other,
        ),
        ("RESET ALL", command_tag::CommandKind::Other),
        ("SAVEPOINT sp_0", command_tag::CommandKind::Savepoint),
        ("SAVEPOINT sp_1", command_tag::CommandKind::Savepoint),
        ("SAVEPOINT sp_2", command_tag::CommandKind::Savepoint),
        ("RELEASE SAVEPOINT sp_1", command_tag::CommandKind::Release),
        (
            "ROLLBACK TO SAVEPOINT sp_0",
            command_tag::CommandKind::Rollback,
        ),
        (
            "ROLLBACK TO SAVEPOINT sp_1",
            command_tag::CommandKind::Rollback,
        ),
        ("COMMIT", command_tag::CommandKind::Commit),
        ("COMMIT AND CHAIN", command_tag::CommandKind::Commit),
        ("ROLLBACK", command_tag::CommandKind::Rollback),
        ("ROLLBACK AND CHAIN", command_tag::CommandKind::Rollback),
    ];

    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .for_each(|bytes| {
            let mut state = TxIsolationState::new();
            for &b in bytes.iter().take(128) {
                let (sql, tag) = stmts[usize::from(b) % stmts.len()];
                let scanned = sql_scan::scan_sql(sql);
                if let Some(effects) = scanned.statements.first() {
                    state.apply_command_complete(tag, effects, (b & 1) == 0);
                }
                if (b % 5) == 0 {
                    state.on_simple_query_error();
                }
                if (b % 3) == 0 {
                    let status = match b % 9 {
                        0 => backend::TransactionStatus::Idle,
                        3 => backend::TransactionStatus::InTransaction,
                        _ => backend::TransactionStatus::Failed,
                    };
                    state.on_ready_for_query(status);
                    if status == backend::TransactionStatus::Idle {
                        assert!(state.tx.is_none());
                        assert!(state.savepoints.is_empty());
                    }
                }
                if tag == command_tag::CommandKind::Commit
                    && !sql.contains("AND CHAIN")
                    && (b & 1) == 1
                {
                    assert!(state.savepoints.is_empty());
                }
                assert!(state.savepoints.len() <= super::MAX_SAVEPOINTS);
            }
        });
}

fn pg_iso_to_level(s: &str) -> fault::IsolationLevel {
    match s.to_ascii_lowercase().as_str() {
        "read committed" => fault::IsolationLevel::ReadCommitted,
        "read uncommitted" => fault::IsolationLevel::ReadUncommitted,
        "repeatable read" => fault::IsolationLevel::RepeatableRead,
        "serializable" => fault::IsolationLevel::Serializable,
        other => panic!("unexpected PG transaction_isolation: {other:?}"),
    }
}

#[derive(Debug, Clone, Copy)]
enum SetScope {
    Local,
    Session,
}

#[derive(Debug, Clone)]
enum OracleOp {
    Begin {
        isolation: Option<fault::IsolationLevel>,
    },
    SetSessionCharacteristics(fault::IsolationLevel),
    SetDefaultIso {
        scope: SetScope,
        level: Option<fault::IsolationLevel>,
    },
    SetTxIsoClause {
        level: fault::IsolationLevel,
    },
    SetTxIso {
        scope: SetScope,
        level: fault::IsolationLevel,
    },
    ResetDefaultIso,
    ResetAll,
    SetDefaultIsoThenDivZero(fault::IsolationLevel),
    DivZero,
    Savepoint(String),
    ReleaseSavepoint(String),
    RollbackToSavepoint(String),
    Commit {
        chain: bool,
    },
    Rollback {
        chain: bool,
    },
}

impl OracleOp {
    fn to_sql(&self) -> String {
        match self {
            Self::Begin { isolation: None } => "BEGIN".to_owned(),
            Self::Begin {
                isolation: Some(lvl),
            } => format!(
                "BEGIN ISOLATION LEVEL {}",
                lvl.as_str().to_ascii_uppercase()
            ),
            Self::SetSessionCharacteristics(lvl) => format!(
                "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL {}",
                lvl.as_str().to_ascii_uppercase()
            ),
            Self::SetDefaultIso { scope, level } => {
                let prefix = match scope {
                    SetScope::Local => "SET LOCAL",
                    SetScope::Session => "SET",
                };
                match level {
                    Some(lvl) => format!(
                        "{prefix} default_transaction_isolation = '{}'",
                        lvl.as_str()
                    ),
                    None => format!("{prefix} default_transaction_isolation = DEFAULT"),
                }
            }
            Self::SetTxIsoClause { level } => format!(
                "SET TRANSACTION ISOLATION LEVEL {}",
                level.as_str().to_ascii_uppercase()
            ),
            Self::SetTxIso { scope, level } => match scope {
                SetScope::Local => {
                    format!("SET LOCAL transaction_isolation = '{}'", level.as_str())
                }
                SetScope::Session => {
                    format!("SET transaction_isolation = '{}'", level.as_str())
                }
            },
            Self::ResetDefaultIso => "RESET default_transaction_isolation".to_owned(),
            Self::ResetAll => "RESET ALL".to_owned(),
            Self::SetDefaultIsoThenDivZero(lvl) => format!(
                "SET default_transaction_isolation = '{}'; SELECT 1/0",
                lvl.as_str()
            ),
            Self::DivZero => "SELECT 1/0".to_owned(),
            Self::Savepoint(name) => format!("SAVEPOINT {name}"),
            Self::ReleaseSavepoint(name) => format!("RELEASE SAVEPOINT {name}"),
            Self::RollbackToSavepoint(name) => format!("ROLLBACK TO SAVEPOINT {name}"),
            Self::Commit { chain: false } => "COMMIT".to_owned(),
            Self::Commit { chain: true } => "COMMIT AND CHAIN".to_owned(),
            Self::Rollback { chain: false } => "ROLLBACK".to_owned(),
            Self::Rollback { chain: true } => "ROLLBACK AND CHAIN".to_owned(),
        }
    }

    fn command_tags(&self) -> Vec<command_tag::CommandKind> {
        match self {
            Self::Begin { .. } => vec![command_tag::CommandKind::Begin],
            Self::SetSessionCharacteristics(_)
            | Self::SetDefaultIso { .. }
            | Self::SetTxIsoClause { .. }
            | Self::SetTxIso { .. }
            | Self::ResetDefaultIso
            | Self::ResetAll
            | Self::DivZero => vec![command_tag::CommandKind::Other],
            Self::SetDefaultIsoThenDivZero(_) => {
                vec![
                    command_tag::CommandKind::Other,
                    command_tag::CommandKind::Other,
                ]
            }
            Self::Savepoint(_) => vec![command_tag::CommandKind::Savepoint],
            Self::ReleaseSavepoint(_) => vec![command_tag::CommandKind::Release],
            Self::RollbackToSavepoint(_) | Self::Rollback { .. } => {
                vec![command_tag::CommandKind::Rollback]
            }
            Self::Commit { .. } => vec![command_tag::CommandKind::Commit],
        }
    }
}

#[derive(Default)]
struct OracleRng(u64);

impl OracleRng {
    fn next(&mut self) -> usize {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        (self.0 >> 33) as usize
    }

    fn pick_level(&mut self) -> fault::IsolationLevel {
        const LEVELS: [fault::IsolationLevel; 4] = [
            fault::IsolationLevel::ReadCommitted,
            fault::IsolationLevel::RepeatableRead,
            fault::IsolationLevel::Serializable,
            fault::IsolationLevel::ReadUncommitted,
        ];
        LEVELS[self.next() % LEVELS.len()]
    }
}

struct OracleTracker {
    model: TxIsolationState,
    in_tx: bool,
    failed: bool,
    savepoints: Vec<String>,
    sp_counter: usize,
}

impl OracleTracker {
    fn new() -> Self {
        Self {
            model: TxIsolationState::new(),
            in_tx: false,
            failed: false,
            savepoints: Vec::new(),
            sp_counter: 0,
        }
    }

    fn next_op(&mut self, rng: &mut OracleRng) -> OracleOp {
        if !self.in_tx {
            return match rng.next() % 8 {
                0 => OracleOp::Begin { isolation: None },
                1 => OracleOp::Begin {
                    isolation: Some(rng.pick_level()),
                },
                2 => OracleOp::SetDefaultIso {
                    scope: SetScope::Session,
                    level: Some(rng.pick_level()),
                },
                3 => OracleOp::SetSessionCharacteristics(rng.pick_level()),
                4 => OracleOp::SetDefaultIso {
                    scope: SetScope::Session,
                    level: None,
                },
                5 => OracleOp::ResetAll,
                6 => OracleOp::SetDefaultIsoThenDivZero(rng.pick_level()),
                _ => OracleOp::ResetDefaultIso,
            };
        }

        if self.failed {
            return match rng.next() % 4 {
                0 => OracleOp::Commit { chain: false },
                1 => OracleOp::Commit { chain: true },
                2 if !self.savepoints.is_empty() => {
                    let idx = rng.next() % self.savepoints.len();
                    OracleOp::RollbackToSavepoint(self.savepoints[idx].clone())
                }
                _ => OracleOp::Rollback { chain: false },
            };
        }

        match rng.next() % 14 {
            0 if self.savepoints.is_empty() => OracleOp::SetTxIsoClause {
                level: rng.pick_level(),
            },
            1 if self.savepoints.is_empty() => OracleOp::SetTxIso {
                scope: SetScope::Local,
                level: rng.pick_level(),
            },
            2 if self.savepoints.is_empty() => OracleOp::SetTxIso {
                scope: SetScope::Session,
                level: rng.pick_level(),
            },
            3 => OracleOp::SetDefaultIso {
                scope: SetScope::Local,
                level: Some(rng.pick_level()),
            },
            4 => OracleOp::SetDefaultIso {
                scope: SetScope::Session,
                level: Some(rng.pick_level()),
            },
            5 => OracleOp::ResetDefaultIso,
            6 => OracleOp::SetDefaultIso {
                scope: SetScope::Session,
                level: None,
            },
            7 => OracleOp::ResetAll,
            8 => OracleOp::DivZero,
            9 if self.savepoints.len() < 5 => {
                self.sp_counter += 1;
                OracleOp::Savepoint(format!("sp_{}", self.sp_counter))
            }
            10 if !self.savepoints.is_empty() => {
                let idx = rng.next() % self.savepoints.len();
                OracleOp::ReleaseSavepoint(self.savepoints[idx].clone())
            }
            11 if !self.savepoints.is_empty() => {
                let idx = rng.next() % self.savepoints.len();
                OracleOp::RollbackToSavepoint(self.savepoints[idx].clone())
            }
            12 => OracleOp::Commit {
                chain: !rng.next().is_multiple_of(2),
            },
            _ => OracleOp::Rollback {
                chain: !rng.next().is_multiple_of(2),
            },
        }
    }

    fn apply_op(&mut self, op: &OracleOp, sql: &str, ok: bool) {
        let scanned = sql_scan::scan_sql(sql);
        let tags = op.command_tags();
        let multi = scanned.statements.len() > 1;

        for (idx, (&raw_tag, effects)) in tags.iter().zip(scanned.statements.iter()).enumerate() {
            let is_last = idx + 1 == tags.len();
            if !ok && is_last {
                if !self.in_tx {
                    if multi {
                        self.model.on_simple_query_error();
                    }
                } else {
                    self.failed = true;
                }
                break;
            }

            let tag = if self.failed && matches!(raw_tag, command_tag::CommandKind::Commit) {
                command_tag::CommandKind::Rollback
            } else {
                raw_tag
            };
            self.model.apply_command_complete(tag, effects, multi);
        }

        if ok {
            self.update_bookkeeping(op);
        }

        let rfq = if !self.in_tx {
            backend::TransactionStatus::Idle
        } else if self.failed {
            backend::TransactionStatus::Failed
        } else {
            backend::TransactionStatus::InTransaction
        };
        self.model.on_ready_for_query(rfq);
    }

    fn update_bookkeeping(&mut self, op: &OracleOp) {
        match op {
            OracleOp::Begin { .. } => {
                self.in_tx = true;
                self.failed = false;
                self.savepoints.clear();
            }
            OracleOp::Commit { chain: false } | OracleOp::Rollback { chain: false } => {
                self.in_tx = false;
                self.failed = false;
                self.savepoints.clear();
            }
            OracleOp::Commit { chain: true } | OracleOp::Rollback { chain: true } => {
                self.in_tx = true;
                self.failed = false;
                self.savepoints.clear();
            }
            OracleOp::Savepoint(name) => {
                self.savepoints.push(name.clone());
            }
            OracleOp::ReleaseSavepoint(name) => {
                if let Some(pos) = self.savepoints.iter().rposition(|s| s == name) {
                    self.savepoints.truncate(pos);
                }
            }
            OracleOp::RollbackToSavepoint(name) => {
                if let Some(pos) = self.savepoints.iter().rposition(|s| s == name) {
                    self.failed = false;
                    self.savepoints.truncate(pos + 1);
                }
            }
            OracleOp::SetSessionCharacteristics(_)
            | OracleOp::SetDefaultIso { .. }
            | OracleOp::SetTxIsoClause { .. }
            | OracleOp::SetTxIso { .. }
            | OracleOp::ResetDefaultIso
            | OracleOp::ResetAll
            | OracleOp::SetDefaultIsoThenDivZero(_)
            | OracleOp::DivZero => {}
        }
    }
}

#[tokio::test]
async fn real_pg_differential_oracle_matches_tx_isolation_state() {
    pgsim_testdb::TestPostgres::with_db(|db| async move {
        let client = db.connect().await.unwrap();
        // Verify PostgreSQL rejects resetting transaction_isolation directly (0A000).
        let reset_err = client
            .batch_execute("BEGIN; RESET transaction_isolation; ROLLBACK;")
            .await
            .unwrap_err();
        assert_eq!(
            reset_err.code().map(|c| c.code()),
            Some("0A000"),
            "expected feature_not_supported for RESET transaction_isolation"
        );
        // `batch_execute` aborts before `ROLLBACK`, so close the failed transaction explicitly.
        client.batch_execute("ROLLBACK;").await.unwrap();

        let mut rng = OracleRng(0x5eed_cafe_1234_5678);
        let mut tracker = OracleTracker::new();

        for step in 0..400usize {
            let op = tracker.next_op(&mut rng);
            let sql = op.to_sql();
            let res = client.batch_execute(&sql).await;
            tracker.apply_op(&op, &sql, res.is_ok());

            match client.query_one("SHOW transaction_isolation", &[]).await {
                Ok(row) => {
                    assert!(
                        !tracker.failed,
                        "step {step} expected PG tx to be Failed after {sql:?}"
                    );
                    let pg_str: String = row.get(0);
                    let pg_level = pg_iso_to_level(&pg_str);
                    let model_level = tracker
                        .model
                        .effective()
                        .unwrap_or(fault::IsolationLevel::ReadCommitted);

                    assert_eq!(
                        model_level, pg_level,
                        "divergence at step {step} after SQL {sql:?}: model={model_level:?} ({:?}) pg={pg_level:?}",
                        tracker.model
                    );
                }
                Err(err) => {
                    assert_eq!(
                        err.code().map(|c| c.code()),
                        Some("25P02"),
                        "unexpected SHOW error at step {step} after {sql:?}: {err:?}"
                    );
                    assert!(
                        tracker.failed,
                        "step {step} PG reported 25P02 Failed but model did not after {sql:?}"
                    );
                }
            }
        }
    })
    .await
    .unwrap();
}
