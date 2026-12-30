use pgwire_core::command_tag;

#[test]
fn command_tag_classification() {
    let cases = [
        (
            "COMMIT",
            command_tag::CommandKind::Commit,
            None,
            true,
            false,
        ),
        (
            "PREPARE TRANSACTION",
            command_tag::CommandKind::PrepareTransaction,
            None,
            true,
            false,
        ),
        (
            "COMMIT PREPARED",
            command_tag::CommandKind::CommitPrepared,
            None,
            true,
            false,
        ),
        (
            "ROLLBACK",
            command_tag::CommandKind::Rollback,
            None,
            false,
            false,
        ),
        (
            "ROLLBACK PREPARED",
            command_tag::CommandKind::RollbackPrepared,
            None,
            false,
            false,
        ),
        ("BEGIN", command_tag::CommandKind::Begin, None, false, false),
        (
            "START TRANSACTION",
            command_tag::CommandKind::StartTransaction,
            None,
            false,
            false,
        ),
        (
            "SAVEPOINT",
            command_tag::CommandKind::Savepoint,
            None,
            false,
            false,
        ),
        (
            "RELEASE",
            command_tag::CommandKind::Release,
            None,
            false,
            false,
        ),
        (
            "INSERT 0 5",
            command_tag::CommandKind::Insert { oid: 0, rows: 5 },
            Some(5),
            false,
            true,
        ),
        (
            "UPDATE 3",
            command_tag::CommandKind::Update { rows: 3 },
            Some(3),
            false,
            true,
        ),
        (
            "DELETE 2",
            command_tag::CommandKind::Delete { rows: 2 },
            Some(2),
            false,
            true,
        ),
        (
            "MERGE 7",
            command_tag::CommandKind::Merge { rows: 7 },
            Some(7),
            false,
            true,
        ),
        (
            "SELECT 42",
            command_tag::CommandKind::Select { rows: 42 },
            Some(42),
            false,
            false,
        ),
        (
            "COPY 100",
            command_tag::CommandKind::Copy { rows: 100 },
            Some(100),
            false,
            true,
        ),
        (
            "CREATE TABLE",
            command_tag::CommandKind::Other,
            None,
            false,
            false,
        ),
    ];

    for (raw, kind, rows, is_commit, is_dml_write) in cases {
        let tag = command_tag::CommandTag::parse(raw);
        assert_eq!(tag.raw(), raw);
        assert_eq!(tag.as_ref(), raw);
        assert_eq!(tag.to_string(), raw);
        assert_eq!(tag.kind(), kind);
        assert_eq!(tag.rows_affected(), rows);
        assert_eq!(tag.is_commit(), is_commit);
        assert_eq!(tag.is_dml_write(), is_dml_write);
        assert_eq!(
            tag.kind().is_begin(),
            matches!(raw, "BEGIN" | "START TRANSACTION")
        );
    }
}
