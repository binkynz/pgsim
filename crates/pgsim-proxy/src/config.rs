//! Proxy configuration types, upstream URL parsing, and named protocol timing constants.

use std::{
    fmt,
    net::{IpAddr, SocketAddr, ToSocketAddrs},
    str::FromStr,
    time::Duration,
};

use pgsim_core::fault;
use pgwire_core::limits;

use crate::error;

/// Default PostgreSQL `deadlock_timeout` safety fallback recommended for test servers.
///
/// Cycle detection runs inside `pgsim` before this threshold; avoiding `1ms` prevents
/// `LockManager` LWLock storms during benign scheduled pauses.
pub const DEFAULT_DEADLOCK_FALLBACK: Duration = Duration::from_millis(30);

/// Lower bound of the recommended PostgreSQL `deadlock_timeout` range in milliseconds.
pub const RECOMMENDED_DEADLOCK_TIMEOUT_MIN_MS: u64 = 20;

/// Upper bound of the recommended PostgreSQL `deadlock_timeout` range in milliseconds.
pub const RECOMMENDED_DEADLOCK_TIMEOUT_MAX_MS: u64 = 50;

/// Default maximum wait for a terminated backend PID to leave `pg_stat_activity`.
pub const DEFAULT_TEARDOWN_TIMEOUT: Duration = Duration::from_secs(10);

/// Default interval between lock-graph polls for blocked backends.
pub const DEFAULT_LOCK_POLL_INTERVAL: Duration = Duration::from_millis(2);

/// Default interval between `pg_stat_activity` polls during backend teardown barriers.
pub const DEFAULT_TEARDOWN_POLL_INTERVAL: Duration = Duration::from_millis(5);

/// Default delay before querying `pg_blocking_pids()` for an in-flight unit awaiting completion.
pub const DEFAULT_WAIT_OBSERVATION_DELAY: Duration = Duration::from_millis(5);

/// Default grace period waiting for a forced-prefix or strict scripted worker to arrive.
pub const DEFAULT_PREFIX_ARRIVAL_TIMEOUT: Duration = Duration::from_millis(500);

/// Default grace period waiting for other registered, non-parked workers to arrive before
/// dispatching a non-strict step in [`LockObservationMode::WaitAndRelationLocks`] mode.
pub const DEFAULT_STEP_ARRIVAL_TIMEOUT: Duration = Duration::from_millis(100);

/// Canonical `application_name` assigned to the out-of-band control connection.
pub const CONTROL_APPLICATION_NAME: &str = "pgsim-control";

/// Default PostgreSQL TCP port used when an upstream URL omits an explicit port.
pub const DEFAULT_POSTGRES_PORT: u16 = 5432;

/// URL scheme accepted for PostgreSQL upstream endpoints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PgScheme {
    /// `postgres://`
    Postgres,
    /// `postgresql://`
    Postgresql,
}

impl PgScheme {
    /// Returns the scheme name without `://`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Postgresql => "postgresql",
        }
    }
}

impl fmt::Display for PgScheme {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Controls whether `pgsim-proxy` queries `pg_locks` for relation- and advisory-lock DPOR
/// footprints.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Hash)]
#[non_exhaustive]
pub enum LockObservationMode {
    /// Query only `pg_blocking_pids()` for wait/deadlock detection (zero `pg_locks` overhead).
    #[default]
    WaitOnly,
    /// Query `pg_blocking_pids()` for waits and `pg_locks` for DPOR relation- and advisory-lock
    /// footprints.
    ///
    /// Because `pg_locks` keys relation entries by `pg_class.oid`, reset SQL run between DPOR
    /// executions must preserve relation OIDs (for example, `TRUNCATE` rather than
    /// `DROP` + `CREATE`).
    WaitAndRelationLocks,
}

/// Configuration for launching a `pgsim-proxy` listener.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ProxyConfig {
    /// Local address on which the proxy accepts worker connections.
    pub listen_addr: SocketAddr,
    /// Parsed upstream PostgreSQL server endpoint (local `trust` or cleartext recommended).
    pub upstream: UpstreamEndpoint,
    /// Wire framing limits enforced on every proxied connection.
    pub frame_limits: limits::FrameLimits,
    /// Maximum wait for backend disappearance after disconnect or injected RST.
    pub teardown_timeout: Duration,
    /// Interval between polls for lock release or blocker updates.
    pub lock_poll_interval: Duration,
    /// Interval between `pg_stat_activity` checks during teardown.
    pub teardown_poll_interval: Duration,
    /// Delay before probing `pg_blocking_pids()` for an in-flight unit.
    pub wait_observation_delay: Duration,
    /// Grace period waiting for an expected forced-prefix or strict scripted worker to arrive
    /// before invoking the scheduling policy and emitting `ScheduleDiverged`.
    pub prefix_arrival_timeout: Duration,
    /// Grace period waiting for other registered, non-parked workers to enqueue a step request
    /// before dispatching a non-strict step in [`LockObservationMode::WaitAndRelationLocks`] mode.
    pub step_arrival_timeout: Duration,
    /// Transaction isolation level used by fault gating policies.
    pub isolation_level: fault::IsolationLevel,
    /// Whether `pg_locks` relation locks are queried for DPOR independence metadata.
    pub lock_observation: LockObservationMode,
}

impl ProxyConfig {
    /// Constructs a [`ProxyConfig`] with crate defaults for limits and polling intervals.
    #[must_use]
    pub fn new(listen_addr: SocketAddr, upstream: UpstreamEndpoint) -> Self {
        Self {
            listen_addr,
            upstream,
            frame_limits: limits::FrameLimits::default(),
            teardown_timeout: DEFAULT_TEARDOWN_TIMEOUT,
            lock_poll_interval: DEFAULT_LOCK_POLL_INTERVAL,
            teardown_poll_interval: DEFAULT_TEARDOWN_POLL_INTERVAL,
            wait_observation_delay: DEFAULT_WAIT_OBSERVATION_DELAY,
            prefix_arrival_timeout: DEFAULT_PREFIX_ARRIVAL_TIMEOUT,
            step_arrival_timeout: DEFAULT_STEP_ARRIVAL_TIMEOUT,
            isolation_level: fault::IsolationLevel::ReadCommitted,
            lock_observation: LockObservationMode::WaitOnly,
        }
    }
}

/// Whether credential passwords are emitted verbatim or replaced with `***`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RedactMode {
    Verbatim,
    Redact,
}

/// Parsed authority userinfo (`user[:password]`) stored once at parse time.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UserInfo {
    user: String,
    password: Option<String>,
}

impl UserInfo {
    fn parse(raw: &str) -> Self {
        match raw.split_once(':') {
            Some((user, password)) => Self {
                user: user.to_owned(),
                password: Some(password.to_owned()),
            },
            None => Self {
                user: raw.to_owned(),
                password: None,
            },
        }
    }

    fn user(&self) -> Option<&str> {
        (!self.user.is_empty()).then_some(self.user.as_str())
    }

    fn fmt_with_mode(&self, f: &mut fmt::Formatter<'_>, mode: RedactMode) -> fmt::Result {
        f.write_str(&self.user)?;

        if let Some(password) = self.password.as_deref() {
            match mode {
                RedactMode::Verbatim => write!(f, ":{password}")?,
                RedactMode::Redact => f.write_str(":***")?,
            }
        }

        Ok(())
    }
}

/// Parsed TCP host preserving bracket semantics for IPv6 literals without re-scanning for `:`.
#[derive(Debug, Clone, PartialEq, Eq)]
enum TcpHost {
    /// Host originally wrapped in `[...]` or produced from [`IpAddr::V6`].
    BracketedIpv6(String),
    /// Hostname or IPv4 literal rendered without brackets.
    Plain(String),
}

impl TcpHost {
    fn from_ip(ip: IpAddr) -> Self {
        match ip {
            IpAddr::V4(v4) => Self::Plain(v4.to_string()),
            IpAddr::V6(v6) => Self::BracketedIpv6(v6.to_string()),
        }
    }

    fn as_str(&self) -> &str {
        match self {
            Self::BracketedIpv6(host) | Self::Plain(host) => host.as_str(),
        }
    }
}

impl fmt::Display for TcpHost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::BracketedIpv6(host) => write!(f, "[{host}]"),
            Self::Plain(host) => f.write_str(host),
        }
    }
}

/// Discriminated endpoint target eliminating the empty-string Unix-socket sentinel.
#[derive(Debug, Clone, PartialEq, Eq)]
enum EndpointTarget {
    Tcp { host: TcpHost, port: u16 },
    UnixSocket,
}

impl EndpointTarget {
    fn from_socket_addr(addr: SocketAddr) -> Self {
        Self::Tcp {
            host: TcpHost::from_ip(addr.ip()),
            port: addr.port(),
        }
    }

    fn host(&self) -> &str {
        match self {
            Self::Tcp { host, .. } => host.as_str(),
            Self::UnixSocket => "",
        }
    }

    const fn port(&self) -> u16 {
        match self {
            Self::Tcp { port, .. } => *port,
            Self::UnixSocket => DEFAULT_POSTGRES_PORT,
        }
    }
}

/// Single parsed `key` or `key=value` query pair retaining percent-encoded wire form.
#[derive(Debug, Clone, PartialEq, Eq)]
struct QueryParam {
    key: String,
    value: Option<String>,
}

impl QueryParam {
    fn parse(pair: &str) -> Self {
        match pair.split_once('=') {
            Some((k, v)) => Self {
                key: k.to_owned(),
                value: Some(v.to_owned()),
            },
            None => Self {
                key: pair.to_owned(),
                value: None,
            },
        }
    }
}

impl fmt::Display for QueryParam {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.key)?;

        if let Some(value) = self.value.as_deref() {
            write!(f, "={value}")?;
        }

        Ok(())
    }
}

/// Parsed query string maintaining insertion order across mutations.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct QueryParams(Vec<QueryParam>);

impl QueryParams {
    fn parse(raw: Option<&str>) -> Self {
        let Some(q) = raw else {
            return Self::default();
        };

        let params = q
            .split('&')
            .filter(|pair| !pair.is_empty())
            .map(QueryParam::parse)
            .collect();

        Self(params)
    }

    fn has_non_empty_host(&self) -> bool {
        self.0
            .iter()
            .any(|p| p.key == "host" && p.value.as_deref().is_some_and(|val| !val.is_empty()))
    }

    fn set(&mut self, key: String, value: String) {
        self.0.retain(|p| p.key != key);
        self.0.push(QueryParam {
            key,
            value: Some(value),
        });
    }

    fn remove(&mut self, key: &str) {
        self.0.retain(|p| p.key != key);
    }

    fn append_option(&mut self, option: &str) {
        let mut kept = Vec::with_capacity(self.0.len());
        let mut options: Vec<String> = Vec::new();
        let mut options_pos = None;

        for param in self.0.drain(..) {
            if param.key == "options" {
                if options_pos.is_none() {
                    options_pos = Some(kept.len());
                }

                if let Some(val) = param.value
                    && !val.is_empty()
                {
                    options.push(val);
                }

                continue;
            }

            kept.push(param);
        }

        if !option.is_empty() {
            options.push(percent_encode_option_value(option));
        }

        if !options.is_empty() {
            let merged = QueryParam {
                key: "options".to_owned(),
                value: Some(options.join("%20")),
            };

            match options_pos {
                Some(pos) => kept.insert(pos, merged),
                None => kept.push(merged),
            }
        }

        self.0 = kept;
    }
}

impl fmt::Display for QueryParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0.is_empty() {
            return Ok(());
        }

        f.write_str("?")?;

        for (idx, param) in self.0.iter().enumerate() {
            if idx > 0 {
                f.write_str("&")?;
            }
            write!(f, "{param}")?;
        }

        Ok(())
    }
}

struct RedactedEndpoint<'a>(&'a UpstreamEndpoint);

impl fmt::Display for RedactedEndpoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_with_mode(f, RedactMode::Redact)
    }
}

/// Parsed upstream PostgreSQL connection endpoint preserving structured URL components.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpstreamEndpoint {
    scheme: PgScheme,
    userinfo: Option<UserInfo>,
    target: EndpointTarget,
    path: String,
    query: QueryParams,
}

impl UpstreamEndpoint {
    /// Parses a `postgres://` or `postgresql://` connection URL.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::InvalidUpstreamUrl`] if the scheme, host, or port is invalid.
    pub fn parse(url: &str) -> Result<Self, error::ProxyError> {
        let (scheme, rest) = if let Some(r) = url.strip_prefix("postgres://") {
            (PgScheme::Postgres, r)
        } else if let Some(r) = url.strip_prefix("postgresql://") {
            (PgScheme::Postgresql, r)
        } else {
            return Err(error::ProxyError::InvalidUpstreamUrl {
                url: redact_url_credentials(url),
                reason: "expected postgres:// or postgresql:// scheme",
            });
        };

        let (before_fragment, _fragment) = match rest.split_once('#') {
            Some((b, f)) => (b, Some(f)),
            None => (rest, None),
        };

        let (before_query, raw_query) = match before_fragment.split_once('?') {
            Some((b, q)) => (b, Some(q)),
            None => (before_fragment, None),
        };
        let query = QueryParams::parse(raw_query);

        let (authority, path) = match before_query.split_once('/') {
            Some((a, p)) => (a, format!("/{p}")),
            None => (before_query, String::new()),
        };

        let (userinfo, host_port) = match authority.rsplit_once('@') {
            Some((u, hp)) => (Some(UserInfo::parse(u)), hp),
            None => (None, authority),
        };

        let target = Self::parse_target(host_port, url, query.has_non_empty_host())?;

        Ok(Self {
            scheme,
            userinfo,
            target,
            path,
            query,
        })
    }

    /// Returns the parsed URL scheme.
    #[must_use]
    pub const fn scheme(&self) -> PgScheme {
        self.scheme
    }

    /// Returns the parsed host string (without IPv6 brackets), or `""` for Unix-socket URLs.
    #[must_use]
    pub fn host(&self) -> &str {
        self.target.host()
    }

    /// Returns the TCP port (defaults to [`DEFAULT_POSTGRES_PORT`]).
    #[must_use]
    pub const fn port(&self) -> u16 {
        self.target.port()
    }

    /// Returns the user component from the URL authority, if present.
    #[must_use]
    pub fn user(&self) -> Option<&str> {
        self.userinfo.as_ref().and_then(UserInfo::user)
    }

    /// Returns the raw (still percent-encoded) database path segment from the URL with any
    /// leading or trailing `/` slashes stripped, if non-empty.
    #[must_use]
    pub fn database(&self) -> Option<&str> {
        let trimmed = self.path.trim_matches('/');

        (!trimmed.is_empty()).then_some(trimmed)
    }

    /// Formats this endpoint with any password component in `userinfo` replaced by `***`.
    #[must_use]
    pub fn redacted_url(&self) -> String {
        RedactedEndpoint(self).to_string()
    }

    /// Resolves the parsed host and port to a [`SocketAddr`].
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] or [`error::ProxyError::InvalidUpstreamUrl`] if the URL
    /// targets a Unix socket without a TCP host or DNS resolution fails / yields no addresses.
    pub fn tcp_addr(&self) -> Result<SocketAddr, error::ProxyError> {
        let EndpointTarget::Tcp { host, port } = &self.target else {
            return Err(error::ProxyError::InvalidUpstreamUrl {
                url: self.redacted_url(),
                reason: "Unix socket URL has no TCP host",
            });
        };

        (host.as_str(), *port)
            .to_socket_addrs()?
            .next()
            .ok_or_else(|| error::ProxyError::InvalidUpstreamUrl {
                url: self.redacted_url(),
                reason: "host did not resolve to any socket address",
            })
    }

    /// Resolves the parsed host and port to a [`SocketAddr`] asynchronously via Tokio DNS lookup.
    ///
    /// # Errors
    ///
    /// Returns [`error::ProxyError::Io`] or [`error::ProxyError::InvalidUpstreamUrl`] if the URL
    /// targets a Unix socket without a TCP host or DNS resolution fails / yields no addresses.
    pub async fn resolve_tcp_addr(&self) -> Result<SocketAddr, error::ProxyError> {
        let EndpointTarget::Tcp { host, port } = &self.target else {
            return Err(error::ProxyError::InvalidUpstreamUrl {
                url: self.redacted_url(),
                reason: "Unix socket URL has no TCP host",
            });
        };

        tokio::net::lookup_host((host.as_str(), *port))
            .await?
            .next()
            .ok_or_else(|| error::ProxyError::InvalidUpstreamUrl {
                url: self.redacted_url(),
                reason: "host did not resolve to any socket address",
            })
    }

    /// Returns a copy with its database path segment replaced by `database`.
    #[must_use]
    pub fn with_database(&self, database: &str) -> Self {
        let mut copy = self.clone();
        let encoded = percent_encode_path_segment(database);

        copy.path = format!("/{encoded}");
        copy
    }

    /// Returns a copy with query parameter `key=value` set or replaced.
    #[must_use]
    pub fn with_query_param(&self, key: &str, value: &str) -> Self {
        let mut copy = self.clone();

        copy.query.set(
            percent_encode_query_key(key),
            percent_encode_query_value(value),
        );
        copy
    }

    /// Returns a copy with a PostgreSQL `options` flag appended, preserving existing options.
    #[must_use]
    pub fn append_option(&self, option: &str) -> Self {
        let mut copy = self.clone();

        copy.query.append_option(option);
        copy
    }

    /// Returns a copy with `application_name` set or replaced.
    #[must_use]
    pub fn with_application_name(&self, app_name: &str) -> Self {
        self.with_query_param("application_name", app_name)
    }

    /// Returns a copy whose host and port are rewritten to `endpoint`, stripping any conflicting
    /// Unix-socket `host` query parameter.
    #[must_use]
    pub fn rewrite_endpoint(&self, endpoint: SocketAddr) -> Self {
        let mut copy = self.clone();

        copy.target = EndpointTarget::from_socket_addr(endpoint);
        copy.query.remove("host");
        copy
    }

    /// Returns a copy targeting `endpoint` with `application_name` set or replaced.
    #[must_use]
    pub fn rewrite_endpoint_with_app_name(&self, endpoint: SocketAddr, app_name: &str) -> Self {
        self.rewrite_endpoint(endpoint)
            .with_application_name(app_name)
    }

    fn fmt_with_mode(&self, f: &mut fmt::Formatter<'_>, mode: RedactMode) -> fmt::Result {
        write!(f, "{}://", self.scheme)?;

        if let Some(userinfo) = self.userinfo.as_ref() {
            userinfo.fmt_with_mode(f, mode)?;
            f.write_str("@")?;
        }

        if let EndpointTarget::Tcp { host, port } = &self.target {
            write!(f, "{host}:{port}")?;
        }

        f.write_str(&self.path)?;
        write!(f, "{}", self.query)
    }

    fn parse_target(
        host_port: &str,
        url: &str,
        has_unix_host: bool,
    ) -> Result<EndpointTarget, error::ProxyError> {
        let (host, port) = if let Some(bracketed) = host_port.strip_prefix('[') {
            let (ipv6, after) =
                bracketed
                    .split_once(']')
                    .ok_or_else(|| error::ProxyError::InvalidUpstreamUrl {
                        url: redact_url_credentials(url),
                        reason: "unclosed IPv6 bracket",
                    })?;
            let port = Self::parse_bracketed_port(after, url)?;

            (TcpHost::BracketedIpv6(ipv6.to_owned()), port)
        } else if let Some((h, p)) = host_port.rsplit_once(':') {
            if h.contains(':') {
                return Err(error::ProxyError::InvalidUpstreamUrl {
                    url: redact_url_credentials(url),
                    reason: "IPv6 host must be bracketed",
                });
            }

            let port = Self::parse_port(p, url)?;

            (TcpHost::Plain(h.to_owned()), port)
        } else {
            (TcpHost::Plain(host_port.to_owned()), DEFAULT_POSTGRES_PORT)
        };

        if host.as_str().is_empty() {
            if has_unix_host {
                return Ok(EndpointTarget::UnixSocket);
            }

            return Err(error::ProxyError::InvalidUpstreamUrl {
                url: redact_url_credentials(url),
                reason: "missing host",
            });
        }

        Ok(EndpointTarget::Tcp { host, port })
    }

    fn parse_bracketed_port(after: &str, url: &str) -> Result<u16, error::ProxyError> {
        if after.is_empty() {
            return Ok(DEFAULT_POSTGRES_PORT);
        }

        let port_str =
            after
                .strip_prefix(':')
                .ok_or_else(|| error::ProxyError::InvalidUpstreamUrl {
                    url: redact_url_credentials(url),
                    reason: "unexpected characters after IPv6 host",
                })?;

        Self::parse_port(port_str, url)
    }

    fn parse_port(raw: &str, url: &str) -> Result<u16, error::ProxyError> {
        raw.parse::<u16>()
            .map_err(|_| error::ProxyError::InvalidUpstreamUrl {
                url: redact_url_credentials(url),
                reason: "invalid TCP port",
            })
    }
}

/// Redacts any password in `scheme://user:password@host...` for safe error reporting.
pub(crate) fn redact_url_credentials(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
    let (authority, suffix) = rest.split_at(authority_end);
    let Some((userinfo, host_port)) = authority.rsplit_once('@') else {
        return url.to_owned();
    };
    let redacted_userinfo = userinfo.split_once(':').map_or_else(
        || userinfo.to_owned(),
        |(user, _pass)| format!("{user}:***"),
    );

    format!("{scheme}://{redacted_userinfo}@{host_port}{suffix}")
}

fn percent_encode_with(input: &str, should_encode: impl Fn(u8) -> bool) -> String {
    use std::fmt::Write as _;

    let mut out = String::with_capacity(input.len());

    for &byte in input.as_bytes() {
        if should_encode(byte) {
            let _ = write!(out, "%{byte:02X}");
        } else {
            out.push(byte as char);
        }
    }

    out
}

const fn is_unreserved(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~')
}

fn percent_encode_path_segment(input: &str) -> String {
    percent_encode_with(input, |b| !(is_unreserved(b) || b == b':'))
}

fn percent_encode_query_key(input: &str) -> String {
    percent_encode_with(input, |b| !is_unreserved(b))
}

fn percent_encode_query_value(input: &str) -> String {
    percent_encode_with(input, |b| !(is_unreserved(b) || b == b':'))
}

fn percent_encode_option_value(input: &str) -> String {
    percent_encode_with(input, |b| {
        !(is_unreserved(b) || matches!(b, b':' | b'=' | b','))
    })
}

impl FromStr for UpstreamEndpoint {
    type Err = error::ProxyError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for UpstreamEndpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_mode(f, RedactMode::Verbatim)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn upstream_endpoint_parses_and_rewrites() {
        let ep: UpstreamEndpoint = "postgres://alice:secret@127.0.0.1:5439/app?sslmode=disable"
            .parse()
            .unwrap();
        assert_eq!(ep.scheme(), PgScheme::Postgres);
        assert_eq!(ep.host(), "127.0.0.1");
        assert_eq!(ep.port(), 5439);
        assert_eq!(ep.user(), Some("alice"));
        assert_eq!(ep.database(), Some("app"));
        assert_eq!(
            ep.tcp_addr().unwrap(),
            "127.0.0.1:5439".parse::<SocketAddr>().unwrap()
        );
        assert_eq!(
            ep.with_application_name("pgsim:1").to_string(),
            "postgres://alice:secret@127.0.0.1:5439/app?sslmode=disable&application_name=pgsim:1"
        );

        let proxy_addr: SocketAddr = "127.0.0.1:6432".parse().unwrap();
        assert_eq!(
            ep.rewrite_endpoint_with_app_name(proxy_addr, "pgsim:7")
                .to_string(),
            "postgres://alice:secret@127.0.0.1:6432/app?sslmode=disable&application_name=pgsim:7"
        );
    }

    #[test]
    fn upstream_endpoint_supports_ipv6_and_default_port() {
        let ep = UpstreamEndpoint::parse("postgresql://postgres@[::1]/postgres").unwrap();
        assert_eq!(ep.scheme(), PgScheme::Postgresql);
        assert_eq!(ep.host(), "::1");
        assert_eq!(ep.port(), DEFAULT_POSTGRES_PORT);
        assert_eq!(
            ep.rewrite_endpoint("[::1]:6433".parse().unwrap())
                .to_string(),
            "postgresql://postgres@[::1]:6433/postgres"
        );
    }

    #[test]
    fn upstream_endpoint_rewrites_database_query_and_options() {
        let ep =
            UpstreamEndpoint::parse("postgres://alice@127.0.0.1:5432/postgres?sslmode=disable")
                .unwrap();

        assert_eq!(
            ep.with_database("app").to_string(),
            "postgres://alice@127.0.0.1:5432/app?sslmode=disable"
        );
        assert_eq!(
            ep.with_query_param("sslmode", "prefer").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?sslmode=prefer"
        );
        assert_eq!(
            ep.append_option("-csearch_path=s1").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?sslmode=disable&options=-csearch_path=s1"
        );

        let with_opts = UpstreamEndpoint::parse(
            "postgres://alice@127.0.0.1:5432/postgres?options=-cwork_mem=4MB&sslmode=disable",
        )
        .unwrap();
        assert_eq!(
            with_opts.append_option("-csearch_path=s1").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?options=-cwork_mem=4MB%20-csearch_path=s1&sslmode=disable"
        );
        assert_eq!(
            with_opts.append_option("").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?options=-cwork_mem=4MB&sslmode=disable"
        );

        let dup_opts = UpstreamEndpoint::parse(
            "postgres://alice@127.0.0.1:5432/postgres?options=-ca=1&options=-cb=2",
        )
        .unwrap();
        assert_eq!(
            dup_opts.append_option("-cc=3").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?options=-ca=1%20-cb=2%20-cc=3"
        );

        let bare_opts = UpstreamEndpoint::parse(
            "postgres://alice@127.0.0.1:5432/postgres?options&sslmode=disable",
        )
        .unwrap();
        assert_eq!(
            bare_opts.append_option("-cc=3").to_string(),
            "postgres://alice@127.0.0.1:5432/postgres?options=-cc=3&sslmode=disable"
        );
    }

    #[test]
    fn upstream_endpoint_rejects_unbracketed_ipv6() {
        let err = UpstreamEndpoint::parse("postgres://2001:db8::1/db").unwrap_err();
        assert!(matches!(err, error::ProxyError::InvalidUpstreamUrl { .. }));
    }

    #[tokio::test]
    async fn upstream_endpoint_resolves_tcp_addr_async() {
        let ep = UpstreamEndpoint::parse("postgres://postgres@127.0.0.1:5439/app").unwrap();

        assert_eq!(
            ep.resolve_tcp_addr().await.unwrap(),
            "127.0.0.1:5439".parse::<SocketAddr>().unwrap()
        );
    }

    #[test]
    fn upstream_endpoint_strips_fragments_and_percent_encodes_rewrites() {
        let ep = UpstreamEndpoint::parse(
            "postgres://alice@127.0.0.1:5432/app?sslmode=disable#ignored-fragment",
        )
        .unwrap();
        assert_eq!(ep.database(), Some("app"));
        assert_eq!(
            ep.to_string(),
            "postgres://alice@127.0.0.1:5432/app?sslmode=disable"
        );

        let rewritten = ep
            .with_database("db?one#two")
            .with_query_param("application_name", "a&b#c?d%e f=g,h")
            .append_option("-csearch_path=s1 s2");
        let reparsed = UpstreamEndpoint::parse(&rewritten.to_string()).unwrap();
        assert_eq!(reparsed.database(), Some("db%3Fone%23two"));
        assert_eq!(
            reparsed.to_string(),
            "postgres://alice@127.0.0.1:5432/db%3Fone%23two?sslmode=disable&application_name=a%26b%23c%3Fd%25e%20f%3Dg%2Ch&options=-csearch_path=s1%20s2"
        );
    }

    #[test]
    fn upstream_endpoint_redacts_credentials_and_supports_unix_sockets() {
        let err =
            UpstreamEndpoint::parse("postgres://alice:s3cr3t@127.0.0.1:badport/app").unwrap_err();
        let msg = err.to_string();
        assert!(!msg.contains("s3cr3t"), "error leaked password: {msg}");
        assert!(
            msg.contains("alice:***"),
            "expected redacted userinfo: {msg}"
        );

        let slashed = UpstreamEndpoint::parse("postgres://alice@127.0.0.1:5432//app/").unwrap();
        assert_eq!(slashed.database(), Some("app"));

        let unix = UpstreamEndpoint::parse("postgres:///app?host=/var/run/postgresql").unwrap();
        assert_eq!(unix.host(), "");
        assert_eq!(unix.database(), Some("app"));
        assert_eq!(unix.to_string(), "postgres:///app?host=/var/run/postgresql");
        assert!(matches!(
            unix.tcp_addr(),
            Err(error::ProxyError::InvalidUpstreamUrl { .. })
        ));

        let tcp_from_unix = unix.rewrite_endpoint("127.0.0.1:6432".parse().unwrap());
        assert_eq!(tcp_from_unix.to_string(), "postgres://127.0.0.1:6432/app");
        assert_eq!(
            tcp_from_unix.tcp_addr().unwrap(),
            "127.0.0.1:6432".parse::<SocketAddr>().unwrap()
        );
    }

    #[test]
    fn upstream_endpoint_redacts_parsed_userinfo_variants() {
        let with_pw =
            UpstreamEndpoint::parse("postgres://alice:p:a:s:s@127.0.0.1:5432/db").unwrap();
        assert_eq!(with_pw.user(), Some("alice"));
        assert_eq!(
            with_pw.redacted_url(),
            "postgres://alice:***@127.0.0.1:5432/db"
        );
        assert_eq!(
            with_pw.to_string(),
            "postgres://alice:p:a:s:s@127.0.0.1:5432/db"
        );

        let empty_pw = UpstreamEndpoint::parse("postgres://alice:@127.0.0.1:5432/db").unwrap();
        assert_eq!(empty_pw.user(), Some("alice"));
        assert_eq!(
            empty_pw.redacted_url(),
            "postgres://alice:***@127.0.0.1:5432/db"
        );

        let no_pw = UpstreamEndpoint::parse("postgres://alice@127.0.0.1:5432/db").unwrap();
        assert_eq!(no_pw.user(), Some("alice"));
        assert_eq!(no_pw.redacted_url(), "postgres://alice@127.0.0.1:5432/db");

        let empty_user = UpstreamEndpoint::parse("postgres://:secret@127.0.0.1:5432/db").unwrap();
        assert_eq!(empty_user.user(), None);
        assert_eq!(
            empty_user.redacted_url(),
            "postgres://:***@127.0.0.1:5432/db"
        );
    }
}
