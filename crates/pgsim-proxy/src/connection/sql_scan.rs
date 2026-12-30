//! Zero-copy PostgreSQL SQL scanner computing redacted FNV-1a fingerprints and transaction /
//! isolation directive effects in a single pass with zero raw SQL retention.

use pgsim_core::{fault, trace};

/// Standard 64-bit FNV-1a offset basis matching [`trace::SqlFingerprint::from_sql`].
const FNV1A_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// Standard 64-bit FNV-1a prime multiplier matching [`trace::SqlFingerprint::from_sql`].
const FNV1A_PRIME: u64 = 0x0100_0000_01b3;

/// Isolation-level state transition parsed from a SQL statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IsolationChange {
    /// Sets the active transaction's isolation level (`BEGIN`, `START TRANSACTION`,
    /// `SET [LOCAL] TRANSACTION`, `SET [LOCAL | SESSION] transaction_isolation`).
    Transaction(fault::IsolationLevel),
    /// Clears any transaction-local isolation override back to the session default
    /// (`SET [LOCAL | SESSION] transaction_isolation = DEFAULT`, `RESET transaction_isolation`).
    ResetTransaction,
    /// Sets the session default isolation level (`SET [SESSION] CHARACTERISTICS AS TRANSACTION`,
    /// `SET [SESSION] default_transaction_isolation`).
    SessionDefault(fault::IsolationLevel),
    /// Clears any session default override back to the server default
    /// (`RESET default_transaction_isolation`, `RESET ALL`, `SET ... DEFAULT`).
    ResetSessionDefault,
}

/// Transaction-ending statement kind distinguishing commit/rollback and `AND CHAIN`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum EndTxKind {
    Commit,
    CommitAndChain,
    Rollback,
    RollbackAndChain,
}

/// Identifier hash for a SQL savepoint name (case-folded for unquoted identifiers, case-sensitive
/// for double-quoted identifiers) without retaining raw SQL text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct SavepointId(u64);

impl SavepointId {
    /// Hashes an identifier token using 64-bit FNV-1a.
    fn from_token(token: Token<'_>) -> Option<Self> {
        let mut hasher = Fnv1aHasher::new();

        match token {
            Token::Ident(s) => {
                for &b in s.as_bytes() {
                    hasher.update(&[b.to_ascii_lowercase()]);
                }
            }
            Token::QuotedIdent(s) => {
                hasher.update(s.as_bytes());
            }
            Token::SingleQuoted { .. } | Token::Eq | Token::Comma | Token::Other => return None,
        }

        Some(Self(hasher.finish().0))
    }
}

/// Per-statement directive retaining transaction boundary transitions in statement order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum StmtEffect {
    Change(IsolationChange),
    BeginWithoutIsolation,
    EndTransaction(EndTxKind),
    Savepoint(SavepointId),
    ReleaseSavepoint(SavepointId),
    RollbackToSavepoint(Option<SavepointId>),
}

/// Result of a single-pass scan over a SQL string without retaining raw SQL text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ScannedSql {
    pub(super) fingerprint: trace::SqlFingerprint,
    pub(super) statements: Vec<Vec<StmtEffect>>,
    pure_tx_control: bool,
}

impl ScannedSql {
    /// Returns `true` when the SQL contains at least one statement and every statement consists
    /// purely of transaction-control directives.
    pub(super) fn is_pure_tx_control(&self) -> bool {
        !self.statements.is_empty() && self.pure_tx_control
    }

    /// Maps [`Self::is_pure_tx_control`] onto [`fault::TxControlSite`].
    pub(super) fn tx_control_site(&self) -> fault::TxControlSite {
        if self.is_pure_tx_control() {
            fault::TxControlSite::TxControl
        } else {
            fault::TxControlSite::Regular
        }
    }

    /// Flattens per-statement effects into a single vector suitable for prepared statements.
    pub(super) fn into_flat_effects(self) -> Vec<StmtEffect> {
        self.statements.into_iter().flatten().collect()
    }
}

/// Scans `sql` once, computing its redacted [`trace::SqlFingerprint`] and per-statement
/// [`StmtEffect`]s in statement order without retaining raw SQL text.
pub(super) fn scan_sql(sql: &str) -> ScannedSql {
    let bytes = sql.as_bytes();
    let mut hasher = Fnv1aHasher::new();
    let mut hashed_pos = 0usize;
    let mut statements = Vec::new();
    let mut pure_tx_control = true;
    let mut current = Vec::new();
    let mut scanner = Lexer::new(sql);

    while let Some(tok) = scanner.next_token() {
        hasher.update(&bytes[hashed_pos..scanner.pos]);
        hashed_pos = scanner.pos;

        match tok {
            LexItem::Semi => {
                if !current.is_empty() {
                    statements.push(parse_statement_effects(&current));
                    pure_tx_control &= is_pure_tx_control_statement(&current);
                    current.clear();
                }
            }
            LexItem::Token(token) => current.push(token),
        }
    }

    hasher.update(&bytes[hashed_pos..bytes.len()]);

    if !current.is_empty() {
        statements.push(parse_statement_effects(&current));
        pure_tx_control &= is_pure_tx_control_statement(&current);
    }

    ScannedSql {
        fingerprint: hasher.finish(),
        statements,
        pure_tx_control,
    }
}

/// Incremental 64-bit FNV-1a hasher synchronized with the lexer cursor.
struct Fnv1aHasher {
    hash: u64,
}

impl Fnv1aHasher {
    const fn new() -> Self {
        Self {
            hash: FNV1A_OFFSET_BASIS,
        }
    }

    fn update(&mut self, bytes: &[u8]) {
        for &byte in bytes {
            self.hash ^= u64::from(byte);
            self.hash = self.hash.wrapping_mul(FNV1A_PRIME);
        }
    }

    const fn finish(self) -> trace::SqlFingerprint {
        trace::SqlFingerprint(self.hash)
    }
}

/// Single lexical token borrowed from the original SQL input without copying SQL text.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Token<'a> {
    Ident(&'a str),
    SingleQuoted { raw: &'a str, escaped: bool },
    QuotedIdent(&'a str),
    Eq,
    Comma,
    Other,
}

impl<'a> Token<'a> {
    fn eq_keyword(self, kw: &str) -> bool {
        matches!(self, Self::Ident(s) if s.eq_ignore_ascii_case(kw))
    }

    fn eq_guc_name(self, name: &str) -> bool {
        matches!(self, Self::Ident(s) | Self::QuotedIdent(s) if s.eq_ignore_ascii_case(name))
    }
}

enum LexItem<'a> {
    Semi,
    Token(Token<'a>),
}

/// Minimal PostgreSQL-aware SQL lexer handling comments (including nested block comments),
/// single-quoted strings (`''` and `E'...'`), dollar-quoted bodies, and double-quoted identifiers.
struct Lexer<'a> {
    src: &'a str,
    pos: usize,
}

impl<'a> Lexer<'a> {
    const fn new(src: &'a str) -> Self {
        Self { src, pos: 0 }
    }

    fn remaining(&self) -> &'a str {
        &self.src[self.pos..]
    }

    fn next_token(&mut self) -> Option<LexItem<'a>> {
        self.skip_ws_and_comments();

        let rest = self.remaining();
        let first = rest.as_bytes().first().copied()?;

        match first {
            b';' => {
                self.pos += 1;
                Some(LexItem::Semi)
            }
            b'=' => {
                self.pos += 1;
                Some(LexItem::Token(Token::Eq))
            }
            b',' => {
                self.pos += 1;
                Some(LexItem::Token(Token::Comma))
            }
            b'\'' => Some(LexItem::Token(self.read_single_quoted(false))),
            b'"' => {
                let raw = self.read_double_quoted();
                Some(LexItem::Token(Token::QuotedIdent(raw)))
            }
            b'$' => {
                if !self.try_skip_dollar_quoted() {
                    self.pos += 1;
                }
                Some(LexItem::Token(Token::Other))
            }
            b if b == b'e' || b == b'E' => {
                if rest.as_bytes().get(1) == Some(&b'\'') {
                    self.pos += 1;
                    Some(LexItem::Token(self.read_single_quoted(true)))
                } else {
                    Some(LexItem::Token(self.read_ident()))
                }
            }
            b if is_ident_start(b) => Some(LexItem::Token(self.read_ident())),
            _ => {
                let step = rest.chars().next().map_or(1, char::len_utf8);
                self.pos += step;
                Some(LexItem::Token(Token::Other))
            }
        }
    }

    fn skip_ws_and_comments(&mut self) {
        loop {
            let bytes = self.src.as_bytes();

            while self.pos < bytes.len() && bytes[self.pos].is_ascii_whitespace() {
                self.pos += 1;
            }

            if self.pos + 1 >= bytes.len() {
                return;
            }

            if bytes[self.pos] == b'-' && bytes[self.pos + 1] == b'-' {
                self.pos += 2;
                while self.pos < bytes.len() && bytes[self.pos] != b'\n' {
                    self.pos += 1;
                }
                continue;
            }

            if bytes[self.pos] == b'/' && bytes[self.pos + 1] == b'*' {
                self.skip_nested_block_comment();
                continue;
            }

            return;
        }
    }

    fn skip_nested_block_comment(&mut self) {
        let bytes = self.src.as_bytes();
        let mut depth = 1usize;

        self.pos += 2;
        while self.pos < bytes.len() && depth > 0 {
            if self.pos + 1 < bytes.len() && bytes[self.pos] == b'/' && bytes[self.pos + 1] == b'*'
            {
                depth += 1;
                self.pos += 2;
            } else if self.pos + 1 < bytes.len()
                && bytes[self.pos] == b'*'
                && bytes[self.pos + 1] == b'/'
            {
                depth -= 1;
                self.pos += 2;
            } else {
                self.pos += 1;
            }
        }
    }

    fn read_single_quoted(&mut self, escape_backslash: bool) -> Token<'a> {
        let bytes = self.src.as_bytes();

        self.pos += 1;
        let start = self.pos;

        while self.pos < bytes.len() {
            let b = bytes[self.pos];

            if escape_backslash && b == b'\\' {
                let next_len = self.src[self.pos + 1..]
                    .chars()
                    .next()
                    .map_or(0, char::len_utf8);
                self.pos += 1 + next_len;
                continue;
            }

            if b == b'\'' {
                if self.pos + 1 < bytes.len() && bytes[self.pos + 1] == b'\'' {
                    self.pos += 2;
                    continue;
                }

                let raw = &self.src[start..self.pos];
                self.pos += 1;

                return Token::SingleQuoted {
                    raw,
                    escaped: escape_backslash,
                };
            }

            self.pos += 1;
        }

        Token::SingleQuoted {
            raw: &self.src[start..self.pos],
            escaped: escape_backslash,
        }
    }

    fn read_double_quoted(&mut self) -> &'a str {
        let bytes = self.src.as_bytes();

        self.pos += 1;
        let start = self.pos;

        while self.pos < bytes.len() {
            if bytes[self.pos] == b'"' {
                if self.pos + 1 < bytes.len() && bytes[self.pos + 1] == b'"' {
                    self.pos += 2;
                    continue;
                }

                let raw = &self.src[start..self.pos];
                self.pos += 1;

                return raw;
            }

            self.pos += 1;
        }

        &self.src[start..self.pos]
    }

    fn try_skip_dollar_quoted(&mut self) -> bool {
        let bytes = self.src.as_bytes();
        let tag_start = self.pos;
        let mut idx = self.pos + 1;

        if idx < bytes.len() && bytes[idx].is_ascii_digit() {
            return false;
        }

        while idx < bytes.len() && bytes[idx] != b'$' {
            let b = bytes[idx];
            if idx == tag_start + 1 && !(b.is_ascii_alphabetic() || b == b'_' || b >= 0x80) {
                return false;
            }
            if !(b.is_ascii_alphanumeric() || b == b'_' || b >= 0x80) {
                return false;
            }
            idx += 1;
        }

        if idx >= bytes.len() || bytes[idx] != b'$' {
            return false;
        }

        let tag = &self.src[tag_start..=idx];
        let body_start = idx + 1;

        if let Some(rel_end) = self.src[body_start..].find(tag) {
            self.pos = body_start + rel_end + tag.len();
        } else {
            self.pos = bytes.len();
        }

        true
    }

    fn read_ident(&mut self) -> Token<'a> {
        let start = self.pos;
        let bytes = self.src.as_bytes();

        self.pos += 1;
        while self.pos < bytes.len() && is_ident_continue(bytes[self.pos]) {
            self.pos += 1;
        }

        Token::Ident(&self.src[start..self.pos])
    }
}

const fn is_ident_start(b: u8) -> bool {
    b.is_ascii_alphabetic() || b == b'_' || b >= 0x80
}

const fn is_ident_continue(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_' || b == b'$' || b >= 0x80
}

fn parse_statement_effects(tokens: &[Token<'_>]) -> Vec<StmtEffect> {
    let Some(&first) = tokens.first() else {
        return Vec::new();
    };

    if first.eq_keyword("BEGIN") {
        return begin_effects(strip_tx_keyword(&tokens[1..]));
    }
    if first.eq_keyword("START") && tokens.get(1).is_some_and(|t| t.eq_keyword("TRANSACTION")) {
        return begin_effects(&tokens[2..]);
    }
    if first.eq_keyword("COMMIT") {
        if tokens.get(1).is_some_and(|t| t.eq_keyword("PREPARED")) {
            return Vec::new();
        }
        return vec![StmtEffect::EndTransaction(commit_kind(&tokens[1..]))];
    }
    if first.eq_keyword("END") {
        return vec![StmtEffect::EndTransaction(commit_kind(&tokens[1..]))];
    }
    if first.eq_keyword("PREPARE") && tokens.get(1).is_some_and(|t| t.eq_keyword("TRANSACTION")) {
        return vec![StmtEffect::EndTransaction(EndTxKind::Commit)];
    }
    if first.eq_keyword("ROLLBACK") {
        return parse_rollback_effects(&tokens[1..]);
    }
    if first.eq_keyword("ABORT") {
        return vec![StmtEffect::EndTransaction(rollback_kind(&tokens[1..]))];
    }
    if first.eq_keyword("SAVEPOINT") {
        return tokens
            .get(1)
            .copied()
            .and_then(SavepointId::from_token)
            .map_or_else(Vec::new, |id| vec![StmtEffect::Savepoint(id)]);
    }
    if first.eq_keyword("RELEASE") {
        let name_tok = if tokens.get(1).is_some_and(|t| t.eq_keyword("SAVEPOINT")) {
            tokens.get(2)
        } else {
            tokens.get(1)
        };
        return name_tok
            .copied()
            .and_then(SavepointId::from_token)
            .map_or_else(Vec::new, |id| vec![StmtEffect::ReleaseSavepoint(id)]);
    }
    if first.eq_keyword("SET") {
        return parse_set_statement(&tokens[1..]);
    }
    if first.eq_keyword("RESET") {
        return parse_reset_statement(&tokens[1..]);
    }

    Vec::new()
}

fn commit_kind(rest: &[Token<'_>]) -> EndTxKind {
    if has_and_chain(strip_tx_keyword(rest)) {
        EndTxKind::CommitAndChain
    } else {
        EndTxKind::Commit
    }
}

fn rollback_kind(rest: &[Token<'_>]) -> EndTxKind {
    if has_and_chain(strip_tx_keyword(rest)) {
        EndTxKind::RollbackAndChain
    } else {
        EndTxKind::Rollback
    }
}

fn parse_rollback_effects(rest: &[Token<'_>]) -> Vec<StmtEffect> {
    if rest.first().is_some_and(|t| t.eq_keyword("PREPARED")) {
        return Vec::new();
    }

    let stripped = strip_tx_keyword(rest);
    if stripped.first().is_some_and(|t| t.eq_keyword("TO")) {
        let name_tok = if stripped.get(1).is_some_and(|t| t.eq_keyword("SAVEPOINT")) {
            stripped.get(2)
        } else {
            stripped.get(1)
        };
        let id = name_tok.copied().and_then(SavepointId::from_token);
        return vec![StmtEffect::RollbackToSavepoint(id)];
    }

    vec![StmtEffect::EndTransaction(rollback_kind(rest))]
}

fn parse_reset_statement(rest: &[Token<'_>]) -> Vec<StmtEffect> {
    let Some(target) = rest.first() else {
        return Vec::new();
    };

    if target.eq_keyword("ALL") || target.eq_guc_name("default_transaction_isolation") {
        return vec![StmtEffect::Change(IsolationChange::ResetSessionDefault)];
    }

    if target.eq_guc_name("transaction_isolation") {
        return vec![StmtEffect::Change(IsolationChange::ResetTransaction)];
    }

    Vec::new()
}

fn strip_tx_keyword<'a>(tokens: &'a [Token<'a>]) -> &'a [Token<'a>] {
    match tokens.first() {
        Some(tok) if tok.eq_keyword("WORK") || tok.eq_keyword("TRANSACTION") => &tokens[1..],
        _ => tokens,
    }
}

fn begin_effects(rest: &[Token<'_>]) -> Vec<StmtEffect> {
    match find_isolation_level_clause(rest) {
        Some(lvl) => vec![
            StmtEffect::BeginWithoutIsolation,
            StmtEffect::Change(IsolationChange::Transaction(lvl)),
        ],
        None => vec![StmtEffect::BeginWithoutIsolation],
    }
}

fn has_and_chain(rest: &[Token<'_>]) -> bool {
    rest.first().is_some_and(|t| t.eq_keyword("AND"))
        && rest.get(1).is_some_and(|t| t.eq_keyword("CHAIN"))
}

fn parse_set_statement(rest: &[Token<'_>]) -> Vec<StmtEffect> {
    let Some(&first) = rest.first() else {
        return Vec::new();
    };

    if first.eq_keyword("LOCAL") {
        if rest.get(1).is_some_and(|t| t.eq_keyword("TRANSACTION"))
            && let Some(lvl) = find_isolation_level_clause(&rest[2..])
        {
            return vec![StmtEffect::Change(IsolationChange::Transaction(lvl))];
        }

        // `SET LOCAL default_transaction_isolation` is intentionally ignored: it cannot change
        // the active transaction's isolation level and reverts at transaction end.
        if let Some(change) = parse_guc_assignment(&rest[1..], "transaction_isolation", true) {
            return vec![StmtEffect::Change(change)];
        }

        return Vec::new();
    }

    if first.eq_keyword("TRANSACTION")
        && let Some(lvl) = find_isolation_level_clause(&rest[1..])
    {
        return vec![StmtEffect::Change(IsolationChange::Transaction(lvl))];
    }

    let after_session = if first.eq_keyword("SESSION") {
        &rest[1..]
    } else {
        rest
    };

    if after_session
        .first()
        .is_some_and(|t| t.eq_keyword("CHARACTERISTICS"))
        && after_session.get(1).is_some_and(|t| t.eq_keyword("AS"))
        && after_session
            .get(2)
            .is_some_and(|t| t.eq_keyword("TRANSACTION"))
        && let Some(lvl) = find_isolation_level_clause(&after_session[3..])
    {
        return vec![StmtEffect::Change(IsolationChange::SessionDefault(lvl))];
    }

    if let Some(change) =
        parse_guc_assignment(after_session, "default_transaction_isolation", false)
    {
        return vec![StmtEffect::Change(change)];
    }

    if let Some(change) = parse_guc_assignment(after_session, "transaction_isolation", true) {
        return vec![StmtEffect::Change(change)];
    }

    Vec::new()
}

fn parse_guc_assignment(
    tokens: &[Token<'_>],
    guc_name: &str,
    tx_scoped: bool,
) -> Option<IsolationChange> {
    if !tokens.first().is_some_and(|t| t.eq_guc_name(guc_name)) {
        return None;
    }

    let sep = tokens.get(1)?;
    if !(matches!(sep, Token::Eq) || sep.eq_keyword("TO")) {
        return None;
    }

    parse_isolation_assignment_value(&tokens[2..], tx_scoped)
}

fn parse_isolation_assignment_value(
    tokens: &[Token<'_>],
    tx_scoped: bool,
) -> Option<IsolationChange> {
    let &first = tokens.first()?;

    if first.eq_keyword("DEFAULT") {
        return Some(if tx_scoped {
            IsolationChange::ResetTransaction
        } else {
            IsolationChange::ResetSessionDefault
        });
    }

    let lvl = if let Token::SingleQuoted { raw, escaped } = first {
        let normalized = normalize_quoted_value(raw, escaped);
        normalized.parse::<fault::IsolationLevel>().ok()?
    } else {
        parse_isolation_tokens(tokens)?
    };

    Some(if tx_scoped {
        IsolationChange::Transaction(lvl)
    } else {
        IsolationChange::SessionDefault(lvl)
    })
}

fn normalize_quoted_value(raw: &str, escaped: bool) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();

    while let Some(ch) = chars.next() {
        if escaped && ch == '\\' {
            if let Some(next) = chars.next() {
                out.push(next);
            }
            continue;
        }

        if ch == '\'' && chars.peek() == Some(&'\'') {
            let _ = chars.next();
            out.push('\'');
            continue;
        }

        out.push(ch);
    }

    out
}

fn find_isolation_level_clause(tokens: &[Token<'_>]) -> Option<fault::IsolationLevel> {
    let mut idx = 0;

    while idx + 2 < tokens.len() {
        if tokens[idx].eq_keyword("ISOLATION") && tokens[idx + 1].eq_keyword("LEVEL") {
            return parse_isolation_tokens(&tokens[idx + 2..]);
        }

        idx += 1;
    }

    None
}

fn parse_isolation_tokens(tokens: &[Token<'_>]) -> Option<fault::IsolationLevel> {
    let first = tokens.first()?;

    if first.eq_keyword("SERIALIZABLE") {
        return Some(fault::IsolationLevel::Serializable);
    }

    let second = tokens.get(1)?;

    if first.eq_keyword("READ") && second.eq_keyword("COMMITTED") {
        return Some(fault::IsolationLevel::ReadCommitted);
    }

    if first.eq_keyword("READ") && second.eq_keyword("UNCOMMITTED") {
        return Some(fault::IsolationLevel::ReadUncommitted);
    }

    if first.eq_keyword("REPEATABLE") && second.eq_keyword("READ") {
        return Some(fault::IsolationLevel::RepeatableRead);
    }

    None
}

fn is_pure_tx_control_statement(tokens: &[Token<'_>]) -> bool {
    let Some(&first) = tokens.first() else {
        return false;
    };

    if first.eq_keyword("BEGIN") {
        return is_valid_tx_modes(strip_tx_keyword(&tokens[1..]));
    }
    if first.eq_keyword("START") && tokens.get(1).is_some_and(|t| t.eq_keyword("TRANSACTION")) {
        return is_valid_tx_modes(&tokens[2..]);
    }
    if first.eq_keyword("COMMIT") || first.eq_keyword("END") || first.eq_keyword("ABORT") {
        return is_valid_end_tx_tail(&tokens[1..]);
    }
    if first.eq_keyword("ROLLBACK") {
        let stripped = strip_tx_keyword(&tokens[1..]);
        if stripped.first().is_some_and(|t| t.eq_keyword("TO")) {
            let after_to = if stripped.get(1).is_some_and(|t| t.eq_keyword("SAVEPOINT")) {
                &stripped[2..]
            } else {
                &stripped[1..]
            };
            return after_to.len() == 1 && SavepointId::from_token(after_to[0]).is_some();
        }
        return is_valid_end_tx_tail(&tokens[1..]);
    }
    if first.eq_keyword("SAVEPOINT") {
        return tokens.len() == 2 && SavepointId::from_token(tokens[1]).is_some();
    }
    if first.eq_keyword("RELEASE") {
        let after = if tokens.get(1).is_some_and(|t| t.eq_keyword("SAVEPOINT")) {
            &tokens[2..]
        } else {
            &tokens[1..]
        };
        return after.len() == 1 && SavepointId::from_token(after[0]).is_some();
    }
    if first.eq_keyword("SET") {
        return is_pure_tx_control_set(&tokens[1..]);
    }
    if first.eq_keyword("RESET") {
        return tokens.len() == 2
            && (tokens[1].eq_guc_name("transaction_isolation")
                || tokens[1].eq_guc_name("default_transaction_isolation"));
    }

    false
}

fn is_valid_end_tx_tail(rest: &[Token<'_>]) -> bool {
    let stripped = strip_tx_keyword(rest);

    stripped.is_empty()
        || (stripped.len() == 2 && stripped[0].eq_keyword("AND") && stripped[1].eq_keyword("CHAIN"))
        || (stripped.len() == 3
            && stripped[0].eq_keyword("AND")
            && stripped[1].eq_keyword("NO")
            && stripped[2].eq_keyword("CHAIN"))
}

fn is_pure_tx_control_set(rest: &[Token<'_>]) -> bool {
    let Some(&first) = rest.first() else {
        return false;
    };

    if first.eq_keyword("LOCAL") {
        if rest.get(1).is_some_and(|t| t.eq_keyword("TRANSACTION")) {
            let modes = &rest[2..];
            return !modes.is_empty() && is_valid_tx_modes(modes);
        }

        return is_exact_guc_isolation_assignment(&rest[1..], "transaction_isolation");
    }

    if first.eq_keyword("TRANSACTION") {
        let modes = &rest[1..];
        return !modes.is_empty() && is_valid_tx_modes(modes);
    }

    let after_session = if first.eq_keyword("SESSION") {
        &rest[1..]
    } else {
        rest
    };

    if after_session
        .first()
        .is_some_and(|t| t.eq_keyword("TRANSACTION"))
    {
        let modes = &after_session[1..];
        return !modes.is_empty() && is_valid_tx_modes(modes);
    }

    if after_session
        .first()
        .is_some_and(|t| t.eq_keyword("CHARACTERISTICS"))
        && after_session.get(1).is_some_and(|t| t.eq_keyword("AS"))
        && after_session
            .get(2)
            .is_some_and(|t| t.eq_keyword("TRANSACTION"))
    {
        let modes = &after_session[3..];
        return !modes.is_empty() && is_valid_tx_modes(modes);
    }

    is_exact_guc_isolation_assignment(after_session, "default_transaction_isolation")
        || is_exact_guc_isolation_assignment(after_session, "transaction_isolation")
}

fn is_exact_guc_isolation_assignment(tokens: &[Token<'_>], guc_name: &str) -> bool {
    if !tokens.first().is_some_and(|t| t.eq_guc_name(guc_name)) {
        return false;
    }

    let Some(sep) = tokens.get(1) else {
        return false;
    };
    if !(matches!(sep, Token::Eq) || sep.eq_keyword("TO")) {
        return false;
    }

    let value = &tokens[2..];
    let Some(&first) = value.first() else {
        return false;
    };

    if first.eq_keyword("DEFAULT") {
        return value.len() == 1;
    }

    if let Token::SingleQuoted { raw, escaped } = first {
        return value.len() == 1
            && normalize_quoted_value(raw, escaped)
                .parse::<fault::IsolationLevel>()
                .is_ok();
    }

    if first.eq_keyword("SERIALIZABLE") {
        return value.len() == 1;
    }

    if value.len() == 2 {
        let second = value[1];
        return (first.eq_keyword("READ")
            && (second.eq_keyword("COMMITTED") || second.eq_keyword("UNCOMMITTED")))
            || (first.eq_keyword("REPEATABLE") && second.eq_keyword("READ"));
    }

    false
}

fn is_valid_tx_modes(mut tokens: &[Token<'_>]) -> bool {
    let mut first = true;

    while !tokens.is_empty() {
        if !first && matches!(tokens.first(), Some(Token::Comma)) {
            tokens = &tokens[1..];
            if tokens.is_empty() {
                return false;
            }
        }
        first = false;

        let Some(consumed) = consume_tx_mode(tokens) else {
            return false;
        };
        tokens = &tokens[consumed..];
    }

    true
}

fn consume_tx_mode(tokens: &[Token<'_>]) -> Option<usize> {
    let first = tokens.first()?;

    if first.eq_keyword("ISOLATION") && tokens.get(1).is_some_and(|t| t.eq_keyword("LEVEL")) {
        let level_tok = tokens.get(2)?;
        if level_tok.eq_keyword("SERIALIZABLE") {
            return Some(3);
        }

        let second = tokens.get(3)?;
        if (level_tok.eq_keyword("READ")
            && (second.eq_keyword("COMMITTED") || second.eq_keyword("UNCOMMITTED")))
            || (level_tok.eq_keyword("REPEATABLE") && second.eq_keyword("READ"))
        {
            return Some(4);
        }

        return None;
    }

    if first.eq_keyword("READ")
        && tokens
            .get(1)
            .is_some_and(|t| t.eq_keyword("WRITE") || t.eq_keyword("ONLY"))
    {
        return Some(2);
    }

    if first.eq_keyword("NOT") && tokens.get(1).is_some_and(|t| t.eq_keyword("DEFERRABLE")) {
        return Some(2);
    }

    if first.eq_keyword("DEFERRABLE") {
        return Some(1);
    }

    None
}

#[cfg(test)]
mod tests;
