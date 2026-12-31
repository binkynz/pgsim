//! Credential redaction helpers for PostgreSQL URLs, libpq conninfo strings, and log text.

use std::fmt;

/// Whether credential passwords are emitted verbatim or replaced with `***`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum RedactMode {
    Verbatim,
    Redact,
}

/// Returns `true` for connection-parameter keys whose values carry secrets.
pub(super) fn is_sensitive_param_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("password") || key.eq_ignore_ascii_case("sslpassword")
}

/// Formats a single `key` or `key=value` query pair, masking secret values when `mode` is
/// [`RedactMode::Redact`].
pub(super) fn fmt_query_param_with_mode(
    f: &mut fmt::Formatter<'_>,
    key: &str,
    value: Option<&str>,
    mode: RedactMode,
) -> fmt::Result {
    f.write_str(key)?;

    if let Some(val) = value {
        if matches!(mode, RedactMode::Redact) && is_sensitive_param_key(key) {
            f.write_str("=***")?;
        } else {
            write!(f, "={val}")?;
        }
    }

    Ok(())
}

/// Appends a single raw `key[=value]` query pair to `out`, masking secret values unconditionally.
fn push_redacted_query_pair(out: &mut String, pair: &str) {
    if let Some((key, _val)) = pair.split_once('=')
        && is_sensitive_param_key(key)
    {
        out.push_str(key);
        out.push_str("=***");
    } else {
        out.push_str(pair);
    }
}

/// Redacts `user:password` authority info to `user:***`.
fn redact_userinfo_segment(userinfo: &str) -> String {
    userinfo.split_once(':').map_or_else(
        || userinfo.to_owned(),
        |(user, _pass)| format!("{user}:***"),
    )
}

/// Redacts sensitive query parameters (`password=...`, `sslpassword=...`) in a URL suffix.
fn redact_query_suffix(suffix: &str) -> String {
    let Some(q_start) = suffix.find('?') else {
        return suffix.to_owned();
    };
    let (before_query, after_qmark) = suffix.split_at(q_start + 1);
    let (query, fragment) = match after_qmark.split_once('#') {
        Some((q, f)) => (q, Some(f)),
        None => (after_qmark, None),
    };

    let mut out = String::with_capacity(suffix.len());
    out.push_str(before_query);

    for (idx, pair) in query.split('&').enumerate() {
        if idx > 0 {
            out.push('&');
        }
        push_redacted_query_pair(&mut out, pair);
    }

    if let Some(frag) = fragment {
        out.push('#');
        out.push_str(frag);
    }

    out
}

fn is_kv_boundary_byte(byte: u8) -> bool {
    matches!(
        byte,
        b' ' | b'\t'
            | b'\r'
            | b'\n'
            | b'?'
            | b'&'
            | b';'
            | b','
            | b'('
            | b'['
            | b'{'
            | b'"'
            | b'\''
    )
}

fn is_unquoted_stop_byte(byte: u8) -> bool {
    matches!(
        byte,
        b' ' | b'\t' | b'\r' | b'\n' | b'&' | b';' | b',' | b')' | b']' | b'}' | b'"' | b'\''
    )
}

/// Redacts `password=`/`sslpassword=` libpq keyword/value parameters (allowing optional horizontal
/// whitespace around `=`, `;`/`?`/`&`/`,` key boundaries, and single- or double-quoted values
/// with backslash escapes).
fn redact_libpq_kv_secrets(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut idx = 0;

    while idx < bytes.len() {
        let at_boundary = idx == 0 || is_kv_boundary_byte(bytes[idx - 1]);
        if at_boundary {
            let mut matched = false;
            for candidate in ["sslpassword", "password"] {
                let end = idx + candidate.len();
                if end <= bytes.len() && bytes[idx..end].eq_ignore_ascii_case(candidate.as_bytes())
                {
                    let mut eq_idx = end;
                    while eq_idx < bytes.len() && matches!(bytes[eq_idx], b' ' | b'\t') {
                        eq_idx += 1;
                    }
                    if eq_idx < bytes.len() && bytes[eq_idx] == b'=' {
                        let mut val_start = eq_idx + 1;
                        while val_start < bytes.len() && matches!(bytes[val_start], b' ' | b'\t') {
                            val_start += 1;
                        }
                        out.push_str(&input[idx..val_start]);
                        idx = val_start;

                        if idx < bytes.len() && matches!(bytes[idx], b'\'' | b'"') {
                            let quote = bytes[idx];
                            idx += 1;
                            while idx < bytes.len() {
                                if bytes[idx] == b'\\' && idx + 1 < bytes.len() {
                                    idx += 2;
                                } else if bytes[idx] == quote {
                                    idx += 1;
                                    break;
                                } else {
                                    idx += 1;
                                }
                            }
                        } else {
                            while idx < bytes.len() && !is_unquoted_stop_byte(bytes[idx]) {
                                idx += 1;
                            }
                        }

                        out.push_str("***");
                        matched = true;
                        break;
                    }
                }
            }
            if matched {
                continue;
            }
        }

        let Some(ch) = input[idx..].chars().next() else {
            break;
        };
        out.push(ch);
        idx += ch.len_utf8();
    }

    out
}

/// Returns `true` when `segment` resembles `host:port` or a bracketed IPv6 literal.
fn is_host_port_like(segment: &str) -> bool {
    if let Some(after_open) = segment.strip_prefix('[') {
        let Some((_host, rest)) = after_open.split_once(']') else {
            return false;
        };
        if rest.is_empty() {
            return true;
        }
        return rest
            .strip_prefix(':')
            .is_some_and(|port| !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit()));
    }

    segment.rsplit_once(':').is_some_and(|(host, port)| {
        !host.is_empty() && !port.is_empty() && port.bytes().all(|b| b.is_ascii_digit())
    })
}

/// Returns `true` when the substring after a candidate `@` looks like a host target (`host:port`
/// or `host/path`) rather than an email domain inside a query parameter or fragment.
fn after_looks_like_host_target(after: &str) -> bool {
    let delim = after.find(['/', '?', '#']).unwrap_or(after.len());
    let auth = &after[..delim];

    is_host_port_like(auth) || after.as_bytes().get(delim) == Some(&b'/')
}

/// Returns `true` when `at_pos` sits inside a real query parameter (`?key=val@...`) or fragment
/// (`#...@...`) after an earlier valid userinfo separator.
fn should_skip_userinfo_candidate(rest: &str, at_pos: usize) -> bool {
    let before = &rest[..at_pos];
    let after = &rest[at_pos + 1..];
    if after_looks_like_host_target(after) {
        return false;
    }

    for (prev_at, _) in before.rmatch_indices('@') {
        if !rest[..prev_at].contains(':') {
            continue;
        }
        let between = &rest[prev_at + 1..at_pos];
        let q_pos = between.find('?');
        let h_pos = between.find('#');

        if let Some(qp) = q_pos
            && h_pos.is_none_or(|hp| qp < hp)
            && between[qp + 1..].contains('=')
        {
            return true;
        }
        if let Some(hp) = h_pos {
            let before_hash = &between[..hp];
            if before_hash.contains('/') || is_host_port_like(before_hash) {
                return true;
            }
        }
    }

    false
}

/// Finds the byte offset of the `@` separating userinfo (containing `:`) from the host target,
/// handling unencoded `@`, `/`, `?`, and `#` in passwords without over-redacting query/fragment
/// `@` values such as `?email=a@b`.
fn find_userinfo_at_pos(rest: &str) -> Option<usize> {
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);

    if let Some((userinfo, _host_port)) = authority.rsplit_once('@')
        && !suffix.contains('@')
        && userinfo.contains(':')
    {
        return Some(userinfo.len());
    }

    for (at_pos, _) in rest.rmatch_indices('@') {
        if !rest[..at_pos].contains(':') {
            continue;
        }
        if should_skip_userinfo_candidate(rest, at_pos) {
            continue;
        }
        return Some(at_pos);
    }

    None
}

/// Redacts a single whitespace-delimited scheme-less token if it carries `user:pass@host`.
fn redact_schemeless_token(token: &str) -> String {
    let Some(at_pos) = find_userinfo_at_pos(token) else {
        return token.to_owned();
    };
    let (userinfo, after) = token.split_at(at_pos);
    let host_and_suffix = &after[1..];
    let redacted_userinfo = redact_userinfo_segment(userinfo);
    let redacted_suffix = redact_query_suffix(host_and_suffix);

    format!("{redacted_userinfo}@{redacted_suffix}")
}

/// Redacts any password in URL userinfo, query parameters, malformed authorities containing
/// unencoded `/`, `?`, `#`, or `@` before the host `@`, or scheme-less libpq conninfo /
/// `user:pass@host` strings.
pub(crate) fn redact_url_credentials(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        let kv_redacted = redact_libpq_kv_secrets(url);
        if !kv_redacted.contains('@') || !kv_redacted.contains(':') {
            return kv_redacted;
        }

        if !kv_redacted.bytes().any(|b| b.is_ascii_whitespace()) {
            return redact_schemeless_token(&kv_redacted);
        }

        let mut out = String::with_capacity(kv_redacted.len());
        let mut idx = 0;
        let bytes = kv_redacted.as_bytes();
        while idx < bytes.len() {
            let is_ws = bytes[idx].is_ascii_whitespace();
            let mut end = idx + 1;
            while end < bytes.len() && bytes[end].is_ascii_whitespace() == is_ws {
                end += 1;
            }
            let slice = &kv_redacted[idx..end];
            if is_ws {
                out.push_str(slice);
            } else {
                out.push_str(&redact_schemeless_token(slice));
            }
            idx = end;
        }

        return out;
    };

    if let Some(at_pos) = find_userinfo_at_pos(rest) {
        let (userinfo, after) = rest.split_at(at_pos);
        let host_and_suffix = &after[1..];
        let redacted_userinfo = redact_userinfo_segment(userinfo);
        let redacted_suffix = redact_query_suffix(host_and_suffix);

        return format!("{scheme}://{redacted_userinfo}@{redacted_suffix}");
    }

    format!("{scheme}://{}", redact_query_suffix(rest))
}

/// Returns `true` for ASCII bytes that commonly wrap an embedded PostgreSQL URL in log text.
const fn is_embedded_url_stop_byte(byte: u8) -> bool {
    byte.is_ascii_whitespace()
        || matches!(byte, b'"' | b'\'' | b'<' | b'>' | b')' | b']' | b'}' | b'`')
}

/// Returns `true` when `byte` is a non-whitespace wrapper delimiter around an embedded URL.
const fn is_embedded_url_wrapper_byte(byte: u8) -> bool {
    matches!(byte, b'"' | b'\'' | b'<' | b'>' | b')' | b']' | b'}' | b'`')
}

/// Computes the exclusive end byte offset of an embedded URL starting at `start`, extending past
/// wrapper-like characters that appear inside userinfo before `@host[:port][/path]` while leaving
/// trailing wrapper delimiters untouched.
fn find_embedded_url_end(input: &str, start: usize, scheme_len: usize) -> usize {
    let bytes = input.as_bytes();
    let mut stop_end = start + scheme_len;
    while stop_end < bytes.len() && !is_embedded_url_stop_byte(bytes[stop_end]) {
        stop_end += 1;
    }

    let mut ws_end = stop_end;
    while ws_end < bytes.len() && !bytes[ws_end].is_ascii_whitespace() {
        ws_end += 1;
    }

    let mut end = stop_end;
    if stop_end < ws_end {
        let tail = &input[stop_end..ws_end];
        let head = &input[start + scheme_len..stop_end];
        let head_has_at = head.contains('@');
        if let Some((before_at, after_at)) = tail.rsplit_once('@')
            && (after_looks_like_host_target(after_at)
                || (!head_has_at && head.contains(':') && !before_at.contains('=')))
        {
            end = ws_end;
            while end > stop_end && is_embedded_url_wrapper_byte(bytes[end - 1]) {
                end -= 1;
            }
        }
    }

    end
}

/// Returns the byte length of a case-insensitive `postgresql://` or `postgres://` prefix at
/// `slice`, or `None` when no PostgreSQL scheme prefix matches.
fn match_pg_url_scheme_len(slice: &[u8]) -> Option<usize> {
    for scheme in ["postgresql://", "postgres://"] {
        let len = scheme.len();
        if slice.len() >= len && slice[..len].eq_ignore_ascii_case(scheme.as_bytes()) {
            return Some(len);
        }
    }

    None
}

/// Redacts all embedded `postgres://` and `postgresql://` URLs inside arbitrary multi-word text.
fn redact_embedded_urls(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut idx = 0;

    while idx < bytes.len() {
        let at_boundary = idx == 0 || !bytes[idx - 1].is_ascii_alphanumeric();
        if at_boundary && let Some(scheme_len) = match_pg_url_scheme_len(&bytes[idx..]) {
            let end = find_embedded_url_end(input, idx, scheme_len);
            out.push_str(&redact_url_credentials(&input[idx..end]));
            idx = end;
            continue;
        }

        let Some(ch) = input[idx..].chars().next() else {
            break;
        };
        out.push(ch);
        idx += ch.len_utf8();
    }

    out
}

/// Redacts embedded PostgreSQL URL credentials and libpq `password`/`sslpassword` key-value
/// secrets inside arbitrary multi-line log or error text.
#[must_use]
pub fn redact_text_credentials(input: &str) -> String {
    let urls_redacted = redact_embedded_urls(input);

    redact_libpq_kv_secrets(&urls_redacted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{config::UpstreamEndpoint, error};

    #[test]
    fn redact_url_credentials_handles_query_malformed_and_schemeless_inputs() {
        let query = redact_url_credentials(
            "postgres://alice@127.0.0.1:5432/db?sslmode=disable&password=qsecret&sslpassword=tsecret",
        );
        assert_eq!(
            query,
            "postgres://alice@127.0.0.1:5432/db?sslmode=disable&password=***&sslpassword=***"
        );

        let slash_in_pw = redact_url_credentials("postgres://alice:foo/bar@127.0.0.1:5432/db");
        assert!(!slash_in_pw.contains("foo/bar"), "leaked: {slash_in_pw}");
        assert!(
            slash_in_pw.contains("alice:***@127.0.0.1:5432/db"),
            "{slash_in_pw}"
        );

        let qmark_in_pw = redact_url_credentials("postgres://alice:foo?bar@127.0.0.1:5432/db");
        assert!(!qmark_in_pw.contains("foo?bar"), "leaked: {qmark_in_pw}");
        assert!(
            qmark_in_pw.contains("alice:***@127.0.0.1:5432/db"),
            "{qmark_in_pw}"
        );

        let kv = redact_url_credentials(
            "host=127.0.0.1 user=alice password='my secret\\'s' sslpassword=tls-pw dbname=app",
        );
        assert!(!kv.contains("my secret"), "leaked: {kv}");
        assert!(!kv.contains("tls-pw"), "leaked: {kv}");
        assert_eq!(
            kv,
            "host=127.0.0.1 user=alice password=*** sslpassword=*** dbname=app"
        );

        let spaced_kv = redact_url_credentials("password = secret");
        assert!(!spaced_kv.contains("secret"), "leaked: {spaced_kv}");
        assert_eq!(spaced_kv, "password = ***");

        let double_quoted_kv = redact_url_credentials(r#"password="my secret\"s" dbname=app"#);
        assert!(
            !double_quoted_kv.contains("my secret"),
            "leaked: {double_quoted_kv}"
        );
        assert_eq!(double_quoted_kv, "password=*** dbname=app");

        let semicolon_kv = redact_url_credentials("host=127.0.0.1;password=secret");
        assert!(!semicolon_kv.contains("secret"), "leaked: {semicolon_kv}");
        assert_eq!(semicolon_kv, "host=127.0.0.1;password=***");

        let hash_in_pw = redact_url_credentials("postgres://alice:pa#ss@127.0.0.1:5432/db");
        assert!(!hash_in_pw.contains("pa#ss"), "leaked: {hash_in_pw}");
        assert!(!hash_in_pw.contains("pa"), "leaked: {hash_in_pw}");
        assert_eq!(hash_in_pw, "postgres://alice:***@127.0.0.1:5432/db");

        let hash_in_pw_with_frag = redact_url_credentials(
            "postgres://alice:pa#ss@127.0.0.1:badport/db?password=qsecret#realfrag",
        );
        assert!(
            !hash_in_pw_with_frag.contains("pa#ss"),
            "leaked: {hash_in_pw_with_frag}"
        );
        assert!(
            !hash_in_pw_with_frag
                .split_once('@')
                .unwrap()
                .0
                .contains("pa"),
            "leaked: {hash_in_pw_with_frag}"
        );
        assert!(
            !hash_in_pw_with_frag.contains("qsecret"),
            "leaked: {hash_in_pw_with_frag}"
        );
        assert_eq!(
            hash_in_pw_with_frag,
            "postgres://alice:***@127.0.0.1:badport/db?password=***#realfrag"
        );

        let hash_in_pw_parse_err =
            UpstreamEndpoint::parse("postgres://alice:pa#ss@127.0.0.1:5432/db").unwrap_err();
        let hash_err_msg = hash_in_pw_parse_err.to_string();
        assert!(matches!(
            hash_in_pw_parse_err,
            error::ProxyError::InvalidUpstreamUrl { .. }
        ));
        assert!(!hash_err_msg.contains("pa#ss"), "leaked: {hash_err_msg}");
        assert!(!hash_err_msg.contains("pa"), "leaked: {hash_err_msg}");
        assert!(
            hash_err_msg.contains("alice:***@127.0.0.1:5432/db"),
            "{hash_err_msg}"
        );

        let schemeless = redact_url_credentials("alice:s3cr3t@127.0.0.1:5432/db?password=qpw");
        assert!(!schemeless.contains("s3cr3t"), "leaked: {schemeless}");
        assert!(!schemeless.contains("qpw"), "leaked: {schemeless}");
        assert_eq!(schemeless, "alice:***@127.0.0.1:5432/db?password=***");

        let schemeless_hash = redact_url_credentials("alice:p#ss@127.0.0.1:5432/db");
        assert_eq!(schemeless_hash, "alice:***@127.0.0.1:5432/db");

        let at_and_hash = redact_url_credentials("postgres://alice:p@ss#word@127.0.0.1:5432/db");
        assert_eq!(at_and_hash, "postgres://alice:***@127.0.0.1:5432/db");

        let at_and_qmark = redact_url_credentials("postgres://alice:p@ss?word@127.0.0.1:5432/db");
        assert_eq!(at_and_qmark, "postgres://alice:***@127.0.0.1:5432/db");

        let at_and_slash = redact_url_credentials("postgres://alice:p@ss/word@127.0.0.1:5432/db");
        assert_eq!(at_and_slash, "postgres://alice:***@127.0.0.1:5432/db");

        let hash_and_query_at =
            redact_url_credentials("postgres://alice:pa#ss@127.0.0.1:5432/db?email=a@b");
        assert_eq!(
            hash_and_query_at,
            "postgres://alice:***@127.0.0.1:5432/db?email=a@b"
        );

        let at_hash_and_query_at =
            redact_url_credentials("postgres://alice:p@ss#word@127.0.0.1:5432/db?email=a@b");
        assert_eq!(
            at_hash_and_query_at,
            "postgres://alice:***@127.0.0.1:5432/db?email=a@b"
        );

        let hash_and_frag_at =
            redact_url_credentials("postgres://alice:pa#ss@127.0.0.1:5432/db#frag@ment");
        assert_eq!(
            hash_and_frag_at,
            "postgres://alice:***@127.0.0.1:5432/db#frag@ment"
        );

        let ipv6_conninfo =
            redact_url_credentials("host=[::1] user=alice@corp.com password=s3cr3t");
        assert_eq!(ipv6_conninfo, "host=[::1] user=alice@corp.com password=***");
    }

    #[test]
    fn redact_text_credentials_redacts_embedded_urls_and_kv_in_log_lines() {
        let line = "connect failed (postgres://alice:s3cr3t@127.0.0.1:5432/db?sslmode=disable&password=qpw) fallback=\"host=127.0.0.1 password=kvpw\" standby=postgresql://bob:b0bpw@127.0.0.1:5433/db ok: café";
        let redacted = redact_text_credentials(line);

        for secret in ["s3cr3t", "qpw", "kvpw", "b0bpw"] {
            assert!(!redacted.contains(secret), "leaked {secret}: {redacted}");
        }

        assert_eq!(
            redacted,
            "connect failed (postgres://alice:***@127.0.0.1:5432/db?sslmode=disable&password=***) fallback=\"host=127.0.0.1 password=***\" standby=postgresql://bob:***@127.0.0.1:5433/db ok: café"
        );

        assert_eq!(
            redact_text_credentials("postgres://alice:pa)ss@127.0.0.1:5432/db"),
            "postgres://alice:***@127.0.0.1:5432/db"
        );
        assert_eq!(
            redact_text_credentials("(postgres://alice:pa)ss@127.0.0.1:5432/db)"),
            "(postgres://alice:***@127.0.0.1:5432/db)"
        );
        assert_eq!(
            redact_text_credentials("postgres://alice:pa]ss@127.0.0.1:5432/db"),
            "postgres://alice:***@127.0.0.1:5432/db"
        );
        assert_eq!(
            redact_text_credentials("postgres://alice:pa}ss@127.0.0.1:5432/db"),
            "postgres://alice:***@127.0.0.1:5432/db"
        );
        assert_eq!(
            redact_text_credentials("\"postgres://alice:pa\"ss@127.0.0.1:5432/db\""),
            "\"postgres://alice:***@127.0.0.1:5432/db\""
        );
        assert_eq!(
            redact_text_credentials("'postgres://alice:pa'ss@127.0.0.1:5432/db'"),
            "'postgres://alice:***@127.0.0.1:5432/db'"
        );
        assert_eq!(
            redact_text_credentials("(password=s3cr3t)"),
            "(password=***)"
        );
        assert_eq!(
            redact_text_credentials("[password=s3cr3t] {password=s3cr3t}"),
            "[password=***] {password=***}"
        );
        assert_eq!(
            redact_text_credentials("password=s3cr3t,host=127.0.0.1"),
            "password=***,host=127.0.0.1"
        );
        assert_eq!(
            redact_text_credentials("(postgres://alice:s3cr3t@127.0.0.1:5432/db),user=a@b.com"),
            "(postgres://alice:***@127.0.0.1:5432/db),user=a@b.com"
        );
    }
}
