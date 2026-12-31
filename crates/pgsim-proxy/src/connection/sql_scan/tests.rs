use pgsim_core::{fault, trace};

use super::{IsolationChange, StmtEffect, scan_sql};

fn detect_isolation_changes(sql: &str) -> Vec<IsolationChange> {
    let scanned = scan_sql(sql);
    assert_eq!(scanned.fingerprint, trace::SqlFingerprint::from_sql(sql));

    scanned
        .into_flat_effects()
        .into_iter()
        .filter_map(|effect| match effect {
            StmtEffect::Change(change) => Some(change),
            StmtEffect::BeginWithoutIsolation
            | StmtEffect::EndTransaction(_)
            | StmtEffect::Savepoint(_)
            | StmtEffect::ReleaseSavepoint(_)
            | StmtEffect::RollbackToSavepoint(_) => None,
        })
        .collect()
}

#[test]
fn detects_all_isolation_directive_forms_case_insensitively() {
    assert_eq!(
        detect_isolation_changes("begin isolation level repeatable read"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert_eq!(
        detect_isolation_changes("BEGIN WORK READ ONLY, ISOLATION LEVEL SERIALIZABLE"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes("BEGIN TRANSACTION ISOLATION LEVEL READ UNCOMMITTED"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::ReadUncommitted
        )]
    );
    assert_eq!(
        detect_isolation_changes("START TRANSACTION ISOLATION LEVEL READ COMMITTED"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::ReadCommitted
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET LOCAL TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes(
            "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ"
        ),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE"),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET default_transaction_isolation = 'repeatable read'"),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET SESSION default_transaction_isolation TO 'SERIALIZABLE'"),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET default_transaction_isolation = read committed"),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::ReadCommitted
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET default_transaction_isolation TO DEFAULT"),
        vec![IsolationChange::ResetSessionDefault]
    );
    assert_eq!(
        detect_isolation_changes("RESET default_transaction_isolation;"),
        vec![IsolationChange::ResetSessionDefault]
    );
    assert_eq!(
        detect_isolation_changes("RESET ALL;"),
        vec![IsolationChange::ResetSessionDefault]
    );
}

#[test]
fn skips_line_nested_block_comments_strings_and_dollar_quotes() {
    let sql = r#"
        -- BEGIN ISOLATION LEVEL SERIALIZABLE;
        /* outer /* nested BEGIN ISOLATION LEVEL SERIALIZABLE */ still comment */
        SELECT 'BEGIN ISOLATION LEVEL REPEATABLE READ; ''still quoted''';
        SELECT $tag$ SET default_transaction_isolation = 'serializable'; $tag$;
        SELECT $$ BEGIN ISOLATION LEVEL SERIALIZABLE $$;
        SELECT $1;
        /* real directive follows */
        SET /* inline */ default_transaction_isolation = /* val */ 'repeatable read';
    "#;
    assert_eq!(
        detect_isolation_changes(sql),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::RepeatableRead
        )]
    );
}

#[test]
fn handles_multi_statement_simple_query_and_invalid_sql() {
    let sql = "BEGIN ISOLATION LEVEL REPEATABLE READ; SELECT 1; SET default_transaction_isolation = 'serializable';";
    assert_eq!(
        detect_isolation_changes(sql),
        vec![
            IsolationChange::Transaction(fault::IsolationLevel::RepeatableRead),
            IsolationChange::SessionDefault(fault::IsolationLevel::Serializable),
        ]
    );

    assert!(detect_isolation_changes("/* unterminated comment").is_empty());
    assert!(detect_isolation_changes("'unterminated string").is_empty());
    assert!(detect_isolation_changes("$$unterminated").is_empty());
    assert!(detect_isolation_changes("BEGIN ISOLATION LEVEL").is_empty());
    assert!(detect_isolation_changes("SET default_transaction_isolation = 'bogus'").is_empty());
    assert!(detect_isolation_changes("SELECT 1").is_empty());
}

#[test]
fn recognizes_transaction_isolation_guc_quoted_names_and_multibyte_escapes() {
    assert_eq!(
        detect_isolation_changes("SET LOCAL transaction_isolation = 'serializable'"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET transaction_isolation TO 'repeatable read'"),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert_eq!(
        detect_isolation_changes("SET SESSION transaction_isolation = DEFAULT"),
        vec![IsolationChange::ResetTransaction]
    );
    assert_eq!(
        detect_isolation_changes(r#"SET "default_transaction_isolation" = 'serializable'"#),
        vec![IsolationChange::SessionDefault(
            fault::IsolationLevel::Serializable
        )]
    );
    assert_eq!(
        detect_isolation_changes(r#"SET LOCAL "transaction_isolation" = 'repeatable read'"#),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::RepeatableRead
        )]
    );
    assert!(
        detect_isolation_changes("SET LOCAL default_transaction_isolation = 'serializable'")
            .is_empty()
    );
    let sql = "SELECT E'\\\u{00e9}'; SET LOCAL transaction_isolation = 'serializable';";
    assert_eq!(
        detect_isolation_changes(sql),
        vec![IsolationChange::Transaction(
            fault::IsolationLevel::Serializable
        )]
    );
}

#[test]
fn fingerprint_matches_reference_fnv1a_for_edge_inputs() {
    let inputs = [
        "",
        "   ",
        "SELECT 1; -- trailing comment",
        "SELECT 'a''b'; /* /* nested */ */ SELECT $t$x$t$;",
        "SELECT E'\\\u{00e9}' /* unterminated",
    ];
    for sql in inputs {
        let scanned = scan_sql(sql);
        assert_eq!(
            scanned.fingerprint,
            trace::SqlFingerprint::from_sql(sql),
            "mismatch for {sql:?}"
        );
    }
}

#[test]
fn bolero_sql_scan_never_panics_matches_fnv1a_and_retains_no_raw_sql() {
    let tokens = [
        "BEGIN",
        "START TRANSACTION",
        "ISOLATION LEVEL SERIALIZABLE",
        "ISOLATION LEVEL REPEATABLE READ",
        "ISOLATION LEVEL READ COMMITTED",
        "ISOLATION LEVEL READ UNCOMMITTED",
        "SET LOCAL transaction_isolation = 'serializable'",
        "SET SESSION default_transaction_isolation TO 'repeatable read'",
        "SET CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "RESET transaction_isolation",
        "RESET default_transaction_isolation",
        "RESET ALL",
        "SAVEPOINT sp_1",
        "RELEASE SAVEPOINT sp_1",
        "ROLLBACK TO SAVEPOINT sp_1",
        "COMMIT AND CHAIN",
        "ROLLBACK AND CHAIN",
        "/* outer /* nested */ comment */",
        "$tag$ BEGIN ISOLATION LEVEL SERIALIZABLE; $tag$",
        "E'it\\'s \\u{00e9}'",
        ";",
        "SELECT 1",
    ];

    bolero::check!()
        .with_type::<Vec<u8>>()
        .with_iterations(256)
        .for_each(|bytes| {
            let mut sql = String::new();
            for &b in bytes.iter().take(48) {
                sql.push_str(tokens[usize::from(b) % tokens.len()]);
                sql.push(' ');
            }
            if let Ok(extra) = std::str::from_utf8(bytes) {
                sql.push_str(extra);
            }

            let scanned = scan_sql(&sql);
            assert_eq!(scanned.fingerprint, trace::SqlFingerprint::from_sql(&sql));
            // StmtEffect is strictly Copy + fixed-size IDs/hashes with zero borrowed SQL text.
            let _effects_copy: Vec<StmtEffect> = scanned.into_flat_effects();
        });
}

#[test]
fn classifies_pure_tx_control_statements_strictly() {
    let pure_cases = [
        "BEGIN",
        "BEGIN;",
        "BEGIN WORK",
        "BEGIN TRANSACTION READ ONLY, ISOLATION LEVEL SERIALIZABLE",
        "/* comment */ BEGIN ISOLATION LEVEL SERIALIZABLE;",
        "START TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "COMMIT",
        "COMMIT;",
        "COMMIT AND CHAIN",
        "COMMIT WORK AND NO CHAIN",
        "END",
        "ROLLBACK",
        "ROLLBACK AND CHAIN",
        "ABORT",
        "SAVEPOINT s1",
        "RELEASE SAVEPOINT s1",
        "RELEASE s1",
        "ROLLBACK TO SAVEPOINT s1",
        "ROLLBACK TO s1",
        "SET TRANSACTION ISOLATION LEVEL SERIALIZABLE",
        "SET LOCAL TRANSACTION READ ONLY",
        "SET SESSION TRANSACTION ISOLATION LEVEL READ COMMITTED",
        "SET LOCAL transaction_isolation = 'serializable'",
        "SET SESSION transaction_isolation TO 'repeatable read'",
        "SET transaction_isolation = DEFAULT",
        "RESET transaction_isolation",
        "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL REPEATABLE READ",
        "SET CHARACTERISTICS AS TRANSACTION READ ONLY, DEFERRABLE",
        "SET default_transaction_isolation = 'serializable'",
        "SET SESSION default_transaction_isolation TO read uncommitted",
        "SET default_transaction_isolation = DEFAULT",
        "RESET default_transaction_isolation;",
        "BEGIN; ; COMMIT;",
    ];
    for sql in pure_cases {
        let scanned = scan_sql(sql);
        assert!(
            scanned.is_pure_tx_control(),
            "expected pure tx control for {sql:?}"
        );
        assert_eq!(scanned.tx_control_site(), fault::TxControlSite::TxControl);
    }

    let regular_cases = [
        "",
        "   ",
        "-- hi",
        "/* comment only */",
        ";;;",
        "SELECT 1",
        "SELECT 1;",
        "BEGIN; SELECT balance FROM accounts WHERE id = 1;",
        "BEGIN READ ONLY; SELECT 1;",
        "SELECT 1; COMMIT;",
        "SET work_mem = '4MB'",
        "SET LOCAL default_transaction_isolation = 'serializable'",
        "RESET ALL",
        "RESET work_mem",
        "PREPARE TRANSACTION 'gid'",
        "COMMIT PREPARED 'gid'",
        "ROLLBACK PREPARED 'gid'",
        "BEGIN extra_token",
        "BEGIN READ ONLY,",
        "COMMIT extra",
        "SAVEPOINT s1 extra",
        "RELEASE SAVEPOINT s1 extra",
        "ROLLBACK TO SAVEPOINT s1 extra",
        "SET TRANSACTION",
        "SET transaction_isolation = 'bogus'",
        "SET transaction_isolation = 'serializable' extra",
        "RESET transaction_isolation extra",
    ];
    for sql in regular_cases {
        let scanned = scan_sql(sql);
        assert!(
            !scanned.is_pure_tx_control(),
            "expected Regular (not pure tx control) for {sql:?}"
        );
        assert_eq!(scanned.tx_control_site(), fault::TxControlSite::Regular);
    }
}

#[test]
fn set_session_transaction_updates_effects_and_is_pure_tx_control() {
    let scanned = scan_sql("SET SESSION TRANSACTION ISOLATION LEVEL SERIALIZABLE");

    assert!(scanned.is_pure_tx_control());
    assert_eq!(
        scanned.into_flat_effects(),
        vec![StmtEffect::Change(IsolationChange::Transaction(
            fault::IsolationLevel::Serializable
        ))]
    );
}
