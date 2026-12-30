//! Zero-copy parser and classifier for PostgreSQL `CommandComplete` (`'C'`) command tags.
//!
//! Tag formats follow <https://www.postgresql.org/docs/current/protocol-message-formats.html>.

use std::fmt;

/// Classified kind of a PostgreSQL `CommandComplete` tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CommandKind {
    /// `COMMIT`.
    Commit,
    /// `PREPARE TRANSACTION`.
    PrepareTransaction,
    /// `COMMIT PREPARED`.
    CommitPrepared,
    /// `ROLLBACK`.
    Rollback,
    /// `ROLLBACK PREPARED`.
    RollbackPrepared,
    /// `BEGIN`.
    Begin,
    /// `START TRANSACTION`.
    StartTransaction,
    /// `SAVEPOINT`.
    Savepoint,
    /// `RELEASE`.
    Release,
    /// `INSERT oid rows`.
    Insert {
        /// Object ID of the inserted row (always `0` on PostgreSQL 12+).
        oid: u64,
        /// Number of inserted rows.
        rows: u64,
    },
    /// `UPDATE rows`.
    Update {
        /// Number of updated rows.
        rows: u64,
    },
    /// `DELETE rows`.
    Delete {
        /// Number of deleted rows.
        rows: u64,
    },
    /// `MERGE rows`.
    Merge {
        /// Number of merged rows.
        rows: u64,
    },
    /// `SELECT rows`.
    Select {
        /// Number of returned rows.
        rows: u64,
    },
    /// `COPY rows`.
    Copy {
        /// Number of copied rows.
        rows: u64,
    },
    /// Any other command tag (DDL, `MOVE`, `FETCH`, `SET`, etc.).
    Other,
}

/// Zero-copy raw and classified `CommandComplete` tag received from PostgreSQL.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CommandTag<'a> {
    raw: &'a str,
    kind: CommandKind,
}

impl<'a> CommandTag<'a> {
    /// Parses a `CommandComplete` tag string without allocating.
    #[must_use]
    pub fn parse(raw: &'a str) -> Self {
        let kind = CommandKind::parse(raw);

        Self { raw, kind }
    }

    /// Returns the original wire tag string.
    #[must_use]
    pub const fn raw(&self) -> &'a str {
        self.raw
    }

    /// Returns the classified [`CommandKind`].
    #[must_use]
    pub const fn kind(&self) -> CommandKind {
        self.kind
    }

    /// Returns the row count reported by DML, `SELECT`, or `COPY` tags, if present.
    #[must_use]
    pub const fn rows_affected(&self) -> Option<u64> {
        self.kind.rows_affected()
    }

    /// Returns `true` for commit-boundary commands (`COMMIT`, `PREPARE TRANSACTION`, `COMMIT PREPARED`).
    #[must_use]
    pub const fn is_commit(&self) -> bool {
        self.kind.is_commit()
    }

    /// Returns `true` for write-capable DML/COPY tags (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`).
    #[must_use]
    pub const fn is_dml_write(&self) -> bool {
        self.kind.is_dml_write()
    }
}

impl CommandKind {
    /// Parses a raw PostgreSQL `CommandComplete` tag into a [`CommandKind`] without allocating.
    #[must_use]
    pub fn parse(raw: &str) -> Self {
        match raw {
            "COMMIT" => return Self::Commit,
            "PREPARE TRANSACTION" => return Self::PrepareTransaction,
            "COMMIT PREPARED" => return Self::CommitPrepared,
            "ROLLBACK" => return Self::Rollback,
            "ROLLBACK PREPARED" => return Self::RollbackPrepared,
            "BEGIN" => return Self::Begin,
            "START TRANSACTION" => return Self::StartTransaction,
            "SAVEPOINT" => return Self::Savepoint,
            "RELEASE" => return Self::Release,
            _ => {}
        }

        let mut parts = raw.split(' ');
        let Some(verb) = parts.next() else {
            return Self::Other;
        };

        match verb {
            "INSERT" => {
                let (Some(oid_s), Some(rows_s), None) = (parts.next(), parts.next(), parts.next())
                else {
                    return Self::Other;
                };

                match (oid_s.parse::<u64>(), rows_s.parse::<u64>()) {
                    (Ok(oid), Ok(rows)) => Self::Insert { oid, rows },
                    _ => Self::Other,
                }
            }
            "UPDATE" => Self::parse_single_count(parts.next(), parts.next())
                .map_or(Self::Other, |rows| Self::Update { rows }),
            "DELETE" => Self::parse_single_count(parts.next(), parts.next())
                .map_or(Self::Other, |rows| Self::Delete { rows }),
            "MERGE" => Self::parse_single_count(parts.next(), parts.next())
                .map_or(Self::Other, |rows| Self::Merge { rows }),
            "SELECT" => Self::parse_single_count(parts.next(), parts.next())
                .map_or(Self::Other, |rows| Self::Select { rows }),
            "COPY" => Self::parse_single_count(parts.next(), parts.next())
                .map_or(Self::Other, |rows| Self::Copy { rows }),
            _ => Self::Other,
        }
    }

    /// Returns the row count reported by DML, `SELECT`, or `COPY` tags, if present.
    #[must_use]
    pub const fn rows_affected(self) -> Option<u64> {
        match self {
            Self::Insert { rows, .. }
            | Self::Update { rows }
            | Self::Delete { rows }
            | Self::Merge { rows }
            | Self::Select { rows }
            | Self::Copy { rows } => Some(rows),
            Self::Commit
            | Self::PrepareTransaction
            | Self::CommitPrepared
            | Self::Rollback
            | Self::RollbackPrepared
            | Self::Begin
            | Self::StartTransaction
            | Self::Savepoint
            | Self::Release
            | Self::Other => None,
        }
    }

    /// Returns `true` for commit-boundary commands (`COMMIT`, `PREPARE TRANSACTION`, `COMMIT PREPARED`).
    #[must_use]
    pub const fn is_commit(self) -> bool {
        matches!(
            self,
            Self::Commit | Self::PrepareTransaction | Self::CommitPrepared
        )
    }

    /// Returns `true` for write-capable DML/COPY tags (`INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY`).
    #[must_use]
    pub const fn is_dml_write(self) -> bool {
        matches!(
            self,
            Self::Insert { .. }
                | Self::Update { .. }
                | Self::Delete { .. }
                | Self::Merge { .. }
                | Self::Copy { .. }
        )
    }

    /// Returns `true` for `BEGIN` or `START TRANSACTION`.
    #[must_use]
    pub const fn is_begin(self) -> bool {
        matches!(self, Self::Begin | Self::StartTransaction)
    }

    fn parse_single_count(first: Option<&str>, second: Option<&str>) -> Option<u64> {
        match (first, second) {
            (Some(rows_s), None) => rows_s.parse::<u64>().ok(),
            _ => None,
        }
    }
}

impl AsRef<str> for CommandTag<'_> {
    fn as_ref(&self) -> &str {
        self.raw
    }
}

impl fmt::Display for CommandTag<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.raw)
    }
}
