//! PostgreSQL connection URL parsing and rewriting helpers delegating to
//! [`pgsim_proxy::config::UpstreamEndpoint`].

use std::net::SocketAddr;

use pgsim_proxy::{config, error as proxy_error};

use crate::error;

/// Parses a `postgres://` or `postgresql://` connection URL into a validated
/// [`config::UpstreamEndpoint`].
///
/// # Errors
///
/// Returns [`error::TestPostgresError::InvalidDatabaseUrl`] if `url` cannot be parsed as a valid
/// PostgreSQL connection URL.
pub fn parse_endpoint(url: &str) -> Result<config::UpstreamEndpoint, error::TestPostgresError> {
    config::UpstreamEndpoint::parse(url).map_err(map_endpoint_error)
}

/// Replaces the database path segment of a `postgres://` or `postgresql://` URL while
/// preserving scheme, credentials, host, port, and query parameters.
///
/// # Errors
///
/// Returns [`error::TestPostgresError::InvalidDatabaseUrl`] if `url` cannot be parsed as a valid
/// PostgreSQL connection URL.
pub fn try_with_database(url: &str, database: &str) -> Result<String, error::TestPostgresError> {
    let ep = parse_endpoint(url)?;

    Ok(ep.with_database(database).to_string())
}

/// Resolves the host and port authority of a `postgres://` or `postgresql://` URL.
///
/// # Errors
///
/// Returns [`error::TestPostgresError::InvalidDatabaseUrl`] or [`error::TestPostgresError::Io`] if
/// the URL lacks a supported scheme, has an invalid port, or fails socket resolution.
pub fn parse_tcp_addr(url: &str) -> Result<SocketAddr, error::TestPostgresError> {
    let ep = parse_endpoint(url)?;

    ep.tcp_addr().map_err(map_endpoint_error)
}

pub(super) fn map_endpoint_error(err: proxy_error::ProxyError) -> error::TestPostgresError {
    match err {
        proxy_error::ProxyError::InvalidUpstreamUrl { url, reason } => {
            error::TestPostgresError::InvalidDatabaseUrl { url, reason }
        }
        proxy_error::ProxyError::Io(io_err) => error::TestPostgresError::Io(io_err),
        other => error::TestPostgresError::Proxy(other),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_helpers_replace_database_segment() {
        assert_eq!(
            try_with_database("postgres://postgres@127.0.0.1:54319/postgres", "pgsim_1").unwrap(),
            "postgres://postgres@127.0.0.1:54319/pgsim_1"
        );
        assert_eq!(
            try_with_database(
                "postgresql://user:pw@[::1]:5434/old_db?sslmode=disable",
                "new_db"
            )
            .unwrap(),
            "postgresql://user:pw@[::1]:5434/new_db?sslmode=disable"
        );
        assert_eq!(
            try_with_database("postgres://postgres@127.0.0.1:5432", "app").unwrap(),
            "postgres://postgres@127.0.0.1:5432/app"
        );
    }

    #[test]
    fn url_helpers_parse_tcp_addrs() {
        assert_eq!(
            parse_tcp_addr("postgres://postgres@127.0.0.1:5433/app").unwrap(),
            "127.0.0.1:5433".parse().unwrap()
        );
        assert_eq!(
            parse_tcp_addr("postgresql://user:pw@[::1]:5434/db?sslmode=disable").unwrap(),
            "[::1]:5434".parse().unwrap()
        );
    }

    #[test]
    fn url_helpers_reject_invalid_urls() {
        assert!(matches!(
            parse_tcp_addr("http://127.0.0.1:5432/db"),
            Err(error::TestPostgresError::InvalidDatabaseUrl { .. })
        ));
        assert!(matches!(
            parse_tcp_addr("postgres:///db"),
            Err(error::TestPostgresError::InvalidDatabaseUrl { .. })
        ));
        assert!(matches!(
            parse_tcp_addr("postgres://127.0.0.1:notaport/db"),
            Err(error::TestPostgresError::InvalidDatabaseUrl { .. })
        ));
        assert!(matches!(
            parse_tcp_addr("postgres://[::1/db"),
            Err(error::TestPostgresError::InvalidDatabaseUrl { .. })
        ));
        assert!(matches!(
            try_with_database("http://127.0.0.1:5432/db", "next"),
            Err(error::TestPostgresError::InvalidDatabaseUrl { .. })
        ));

        let err = parse_tcp_addr("postgres://alice:topsecret@127.0.0.1:notaport/db").unwrap_err();
        assert!(!err.to_string().contains("topsecret"));
        assert!(err.to_string().contains("alice:***"));

        for raw_url in [
            "postgres://alice:pa#ss@127.0.0.1:5432/db",
            "postgres://alice:pa#ss@127.0.0.1:badport/db",
            "postgres://alice:pa#ss@127.0.0.1:99999/db#realfrag",
        ] {
            let err = parse_tcp_addr(raw_url).unwrap_err();
            let msg = err.to_string();
            assert!(!msg.contains("pa#ss"), "leaked pa#ss in {msg}");
            assert!(!msg.contains("pa"), "leaked pa in {msg}");
            assert!(
                msg.contains("alice:***"),
                "expected redacted userinfo: {msg}"
            );
        }
    }
}
