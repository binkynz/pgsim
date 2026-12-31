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
#[derive(Clone, PartialEq, Eq)]
struct UserInfo {
    user: String,
    password: Option<String>,
}

impl fmt::Debug for UserInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UserInfo")
            .field("user", &self.user)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .finish()
    }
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
#[derive(Clone, PartialEq, Eq)]
struct QueryParam {
    key: String,
    value: Option<String>,
}

impl fmt::Debug for QueryParam {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let masked_value = match self.value.as_deref() {
            Some(_) if is_sensitive_param_key(&self.key) => Some("***"),
            other => other,
        };

        f.debug_struct("QueryParam")
            .field("key", &self.key)
            .field("value", &masked_value)
            .finish()
    }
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

    fn fmt_with_mode(&self, f: &mut fmt::Formatter<'_>, mode: RedactMode) -> fmt::Result {
        f.write_str(&self.key)?;

        if let Some(value) = self.value.as_deref() {
            if matches!(mode, RedactMode::Redact) && is_sensitive_param_key(&self.key) {
                f.write_str("=***")?;
            } else {
                write!(f, "={value}")?;
            }
        }

        Ok(())
    }
}

impl fmt::Display for QueryParam {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_mode(f, RedactMode::Verbatim)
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
    fn fmt_with_mode(&self, f: &mut fmt::Formatter<'_>, mode: RedactMode) -> fmt::Result {
        if self.0.is_empty() {
            return Ok(());
        }

        f.write_str("?")?;

        for (idx, param) in self.0.iter().enumerate() {
            if idx > 0 {
                f.write_str("&")?;
            }
            param.fmt_with_mode(f, mode)?;
        }

        Ok(())
    }
}

impl fmt::Display for QueryParams {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.fmt_with_mode(f, RedactMode::Verbatim)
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
        self.query.fmt_with_mode(f, mode)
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

/// Returns `true` for connection-parameter keys whose values carry secrets.
fn is_sensitive_param_key(key: &str) -> bool {
    key.eq_ignore_ascii_case("password") || key.eq_ignore_ascii_case("sslpassword")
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
        if let Some((key, _val)) = pair.split_once('=')
            && is_sensitive_param_key(key)
        {
            out.push_str(key);
            out.push_str("=***");
        } else {
            out.push_str(pair);
        }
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

    #[test]
    fn upstream_endpoint_and_proxy_config_debug_mask_passwords() {
        let ep = UpstreamEndpoint::parse(
            "postgres://alice:ultra-secret@127.0.0.1:5432/db?password=query-secret&sslpassword=tls-secret",
        )
        .unwrap();
        let cfg = ProxyConfig::new("127.0.0.1:0".parse().unwrap(), ep.clone());

        let ep_debug = format!("{ep:?}");
        let cfg_debug = format!("{cfg:?}");
        assert!(
            !ep_debug.contains("ultra-secret"),
            "Endpoint Debug leaked password: {ep_debug}"
        );
        assert!(
            !ep_debug.contains("query-secret"),
            "Endpoint Debug leaked query password: {ep_debug}"
        );
        assert!(
            !ep_debug.contains("tls-secret"),
            "Endpoint Debug leaked sslpassword: {ep_debug}"
        );
        assert!(
            !cfg_debug.contains("ultra-secret"),
            "ProxyConfig Debug leaked password: {cfg_debug}"
        );
        assert!(
            !cfg_debug.contains("query-secret"),
            "ProxyConfig Debug leaked query password: {cfg_debug}"
        );
        assert!(
            !cfg_debug.contains("tls-secret"),
            "ProxyConfig Debug leaked sslpassword: {cfg_debug}"
        );
        assert!(
            ep_debug.contains("***"),
            "expected masked password in Debug: {ep_debug}"
        );

        let redacted = ep.redacted_url();
        assert!(
            !redacted.contains("ultra-secret"),
            "leaked userinfo: {redacted}"
        );
        assert!(
            !redacted.contains("query-secret"),
            "leaked password param: {redacted}"
        );
        assert!(
            !redacted.contains("tls-secret"),
            "leaked sslpassword param: {redacted}"
        );
        assert_eq!(
            redacted,
            "postgres://alice:***@127.0.0.1:5432/db?password=***&sslpassword=***"
        );
    }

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
