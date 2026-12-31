//! Feature-gated upstream and client TLS termination configuration for `pgsim-proxy`.
//!
//! All certificate chains, private keys, and server names are parsed at construction time so
//! partially configured TLS states (such as a certificate without a key or a CA file with TLS
//! disabled) are unrepresentable. All `rustls` builders explicitly pass
//! `rustls::crypto::ring::default_provider()` so initialization never depends on a process-global
//! crypto provider.

#[cfg(feature = "tls")]
use std::path::Path;
use std::path::PathBuf;
#[cfg(feature = "tls")]
use std::{
    fmt, fs,
    future::Future,
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};

use pgwire_core::handshake;
#[cfg(feature = "tls")]
use rustls::{
    ClientConfig, DigitallySignedStruct, Error as RustlsError, RootCertStore, ServerConfig,
    SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature},
    server::ParsedCertificate,
};
#[cfg(feature = "tls")]
use rustls_pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime, pem::PemObject};
use thiserror::Error;
#[cfg(feature = "tls")]
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
#[cfg(feature = "tls")]
use tokio_postgres::tls as pg_tls;
#[cfg(feature = "tls")]
use tokio_rustls::{TlsAcceptor, TlsConnector, client::TlsStream as ClientTlsStream};

/// Focused error type for TLS configuration parsing, certificate loading, and handshake failures.
#[derive(Debug, Error)]
#[non_exhaustive]
pub enum TlsError {
    /// Upstream host could not be parsed as a DNS name or IP address for TLS SNI / verification.
    #[error("invalid TLS server name `{host}`: {reason}")]
    InvalidServerName {
        /// Raw hostname or IP literal supplied by the caller.
        host: String,
        /// Explanation of why parsing failed.
        reason: String,
    },
    /// Reading a PEM certificate or key file from disk failed.
    #[error("failed to read TLS PEM file `{}`: {source}", path.display())]
    ReadPem {
        /// Path of the unreadable PEM file.
        path: PathBuf,
        /// Underlying filesystem I/O error.
        #[source]
        source: std::io::Error,
    },
    /// Decoding PEM-encoded X.509 certificates failed.
    #[error("failed to parse TLS certificate chain: {detail}")]
    ParseCerts {
        /// Diagnostic description from the PEM parser.
        detail: String,
    },
    /// Decoding a PEM-encoded private key failed.
    #[error("failed to parse TLS private key: {detail}")]
    ParsePrivateKey {
        /// Diagnostic description from the PEM parser.
        detail: String,
    },
    /// A PEM certificate input contained zero certificates.
    #[error("TLS certificate PEM contained no certificates")]
    NoCertificates,
    /// A PEM private key input contained zero private keys.
    #[error("TLS private key PEM contained no private key")]
    NoPrivateKey,
    /// Loading platform root certificates via `rustls-native-certs` yielded no usable roots.
    #[error("failed to load native root certificates: {detail}")]
    NativeCerts {
        /// Diagnostic detail describing the root-store load failure.
        detail: String,
    },
    /// Constructing a `rustls` client or server configuration failed.
    #[error("failed to build rustls configuration: {detail}")]
    BuildConfig {
        /// Diagnostic detail from `rustls`.
        detail: String,
    },
    /// A TLS handshake over a TCP connection failed.
    #[error("TLS handshake failed: {0}")]
    Handshake(#[source] std::io::Error),
    /// A TLS mode was requested in a build compiled without the `tls` Cargo feature.
    #[error("pgsim-proxy was built without the `tls` feature")]
    FeatureDisabled,
}

/// Combined upstream and client TLS policy carried by [`crate::config::ProxyConfig`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct TlsPolicy {
    /// Policy for proxy-to-PostgreSQL upstream connections (and the out-of-band control link).
    pub upstream: UpstreamTls,
    /// Policy for client-to-proxy startup `SSLRequest` negotiation.
    pub client: ClientTls,
}

impl TlsPolicy {
    /// Constructs a plaintext [`TlsPolicy`] with upstream TLS disabled and client TLS declined.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            upstream: UpstreamTls::Disabled,
            client: ClientTls::Decline,
        }
    }

    /// Replaces the upstream TLS policy.
    #[must_use]
    pub fn with_upstream(mut self, upstream: UpstreamTls) -> Self {
        self.upstream = upstream;
        self
    }

    /// Replaces the client TLS termination policy.
    #[must_use]
    pub fn with_client(mut self, client: ClientTls) -> Self {
        self.client = client;
        self
    }
}

/// Policy governing TLS negotiation on connections from `pgsim-proxy` to upstream PostgreSQL.
///
/// Out-of-band `CancelRequest` packets remain plaintext per the PostgreSQL wire protocol.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum UpstreamTls {
    /// Do not send `SSLRequest` to upstream PostgreSQL; connect over plaintext TCP.
    #[default]
    Disabled,
    /// Encrypt the upstream connection using a pre-validated [`VerifiedClientTls`] configuration
    /// whose certificate verifier is bound at construction time to the selected mode.
    #[cfg(feature = "tls")]
    Enabled(VerifiedClientTls),
}

impl UpstreamTls {
    /// Returns `true` when upstream TLS negotiation is enabled.
    #[must_use]
    pub const fn is_enabled(&self) -> bool {
        !matches!(self, Self::Disabled)
    }

    /// Returns the validated client TLS configuration when upstream TLS is enabled.
    #[cfg(feature = "tls")]
    #[must_use]
    pub const fn client_tls(&self) -> Option<&VerifiedClientTls> {
        match self {
            Self::Disabled => None,
            Self::Enabled(cfg) => Some(cfg),
        }
    }

    /// Constructs an upstream TLS policy that encrypts traffic without verifying the server
    /// certificate (matches libpq `sslmode=require`).
    ///
    /// Use [`Self::verify_ca_system`], [`Self::verify_ca_pem_file`], [`Self::verify_ca_pem_bytes`],
    /// [`Self::verify_full_system`], [`Self::verify_full_pem_file`], or
    /// [`Self::verify_full_pem_bytes`] when authenticating the upstream server.
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if `server_name` is invalid or `rustls` configuration fails.
    #[cfg(feature = "tls")]
    pub fn require(server_name: &str) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::no_verify(server_name)?))
    }

    /// Constructs an upstream TLS policy verifying the server certificate chains to platform native
    /// root certificates without matching the hostname or IP (matches libpq `sslmode=verify-ca`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if `server_name` is invalid, native roots cannot be loaded, or
    /// `rustls` configuration fails.
    #[cfg(feature = "tls")]
    pub fn verify_ca_system(server_name: &str) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::ca_only_system(
            server_name,
        )?))
    }

    /// Constructs an upstream TLS policy verifying the server certificate chains to PEM root
    /// certificates read from `ca_path` without matching the hostname or IP (matches libpq
    /// `sslmode=verify-ca`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if reading or parsing `ca_path` fails or `server_name` is invalid.
    #[cfg(feature = "tls")]
    pub fn verify_ca_pem_file(server_name: &str, ca_path: &Path) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::ca_only_pem_file(
            server_name,
            ca_path,
        )?))
    }

    /// Constructs an upstream TLS policy verifying the server certificate chains to PEM-encoded
    /// root certificate bytes without matching the hostname or IP (matches libpq
    /// `sslmode=verify-ca`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if parsing `ca_pem` fails, yields no certificates, or `server_name`
    /// is invalid.
    #[cfg(feature = "tls")]
    pub fn verify_ca_pem_bytes(server_name: &str, ca_pem: &[u8]) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::ca_only_pem_bytes(
            server_name,
            ca_pem,
        )?))
    }

    /// Constructs an upstream TLS policy verifying both the CA chain and hostname/IP via WebPKI
    /// using platform native root certificates (matches libpq `sslmode=verify-full`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if `server_name` is invalid, native roots cannot be loaded, or
    /// `rustls` configuration fails.
    #[cfg(feature = "tls")]
    pub fn verify_full_system(server_name: &str) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::web_pki_system(
            server_name,
        )?))
    }

    /// Constructs an upstream TLS policy verifying both the CA chain and hostname/IP via WebPKI
    /// using PEM root certificates read from `ca_path` (matches libpq `sslmode=verify-full`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if reading or parsing `ca_path` fails or `server_name` is invalid.
    #[cfg(feature = "tls")]
    pub fn verify_full_pem_file(server_name: &str, ca_path: &Path) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::web_pki_pem_file(
            server_name,
            ca_path,
        )?))
    }

    /// Constructs an upstream TLS policy verifying both the CA chain and hostname/IP via WebPKI
    /// using PEM-encoded root certificate bytes (matches libpq `sslmode=verify-full`).
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if parsing `ca_pem` fails, yields no certificates, or `server_name`
    /// is invalid.
    #[cfg(feature = "tls")]
    pub fn verify_full_pem_bytes(server_name: &str, ca_pem: &[u8]) -> Result<Self, TlsError> {
        Ok(Self::Enabled(VerifiedClientTls::web_pki_pem_bytes(
            server_name,
            ca_pem,
        )?))
    }
}

/// Policy governing TLS termination on incoming client connections to `pgsim-proxy`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClientTls {
    /// Reply `b'N'` to client `SSLRequest` frames and remain plaintext.
    #[default]
    Decline,
    /// Reply `b'S'` to the first client `SSLRequest` and terminate TLS using the parsed server
    /// certificate chain and private key.
    ///
    /// `SCRAM-SHA-256-PLUS` channel binding is rejected with
    /// [`crate::error::ProxyError::ChannelBindingUnsupported`]; clients may fall back to
    /// `SCRAM-SHA-256`.
    #[cfg(feature = "tls")]
    Terminate(VerifiedServerTls),
}

impl ClientTls {
    /// Maps this client TLS policy to the sans-IO `pgwire-core` [`handshake::SslPolicy`].
    #[must_use]
    pub const fn ssl_policy(&self) -> handshake::SslPolicy {
        match self {
            Self::Decline => handshake::SslPolicy::Decline,
            #[cfg(feature = "tls")]
            Self::Terminate(_) => handshake::SslPolicy::Accept,
        }
    }
}

#[cfg(feature = "tls")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum UpstreamVerifyMode {
    Require,
    VerifyCa,
    VerifyFull,
}

/// Pre-parsed client TLS configuration, bound verification mode, and target server name.
///
/// Construct via [`UpstreamTls`] factory methods so the verifier always matches the selected mode.
/// Equality compares the verification mode, shared `Arc<ClientConfig>` handle identity, and
/// `server_name`.
#[cfg(feature = "tls")]
#[derive(Clone)]
pub struct VerifiedClientTls {
    mode: UpstreamVerifyMode,
    config: Arc<ClientConfig>,
    server_name: ServerName<'static>,
}

#[cfg(feature = "tls")]
impl fmt::Debug for VerifiedClientTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedClientTls")
            .field("mode", &self.mode)
            .field("server_name", &self.server_name)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "tls")]
impl PartialEq for VerifiedClientTls {
    fn eq(&self, other: &Self) -> bool {
        self.mode == other.mode
            && Arc::ptr_eq(&self.config, &other.config)
            && self.server_name == other.server_name
    }
}

#[cfg(feature = "tls")]
impl Eq for VerifiedClientTls {}

#[cfg(feature = "tls")]
impl VerifiedClientTls {
    fn no_verify(server_name: &str) -> Result<Self, TlsError> {
        let server_name = parse_server_name(server_name)?;
        let provider = ring_provider();
        let verifier = Arc::new(NoCertVerifier::new(Arc::clone(&provider)));
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(map_rustls_build_error)?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();

        Ok(Self {
            mode: UpstreamVerifyMode::Require,
            config: Arc::new(config),
            server_name,
        })
    }

    fn ca_only_system(server_name: &str) -> Result<Self, TlsError> {
        let roots = load_system_roots()?;

        Self::ca_only_with_roots(server_name, roots)
    }

    fn ca_only_pem_file(server_name: &str, ca_path: &Path) -> Result<Self, TlsError> {
        let pem = read_pem_file(ca_path)?;

        Self::ca_only_pem_bytes(server_name, &pem)
    }

    fn ca_only_pem_bytes(server_name: &str, ca_pem: &[u8]) -> Result<Self, TlsError> {
        let roots = load_pem_roots(ca_pem)?;

        Self::ca_only_with_roots(server_name, roots)
    }

    fn web_pki_system(server_name: &str) -> Result<Self, TlsError> {
        let roots = load_system_roots()?;

        Self::web_pki_with_roots(server_name, roots)
    }

    fn web_pki_pem_file(server_name: &str, ca_path: &Path) -> Result<Self, TlsError> {
        let pem = read_pem_file(ca_path)?;

        Self::web_pki_pem_bytes(server_name, &pem)
    }

    fn web_pki_pem_bytes(server_name: &str, ca_pem: &[u8]) -> Result<Self, TlsError> {
        let roots = load_pem_roots(ca_pem)?;

        Self::web_pki_with_roots(server_name, roots)
    }

    fn ca_only_with_roots(server_name: &str, roots: RootCertStore) -> Result<Self, TlsError> {
        let server_name = parse_server_name(server_name)?;
        let provider = ring_provider();
        let verifier = Arc::new(CaOnlyVerifier::new(Arc::new(roots), Arc::clone(&provider)));
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(map_rustls_build_error)?
            .dangerous()
            .with_custom_certificate_verifier(verifier)
            .with_no_client_auth();

        Ok(Self {
            mode: UpstreamVerifyMode::VerifyCa,
            config: Arc::new(config),
            server_name,
        })
    }

    fn web_pki_with_roots(server_name: &str, roots: RootCertStore) -> Result<Self, TlsError> {
        let server_name = parse_server_name(server_name)?;
        let provider = ring_provider();
        let config = ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(map_rustls_build_error)?
            .with_root_certificates(roots)
            .with_no_client_auth();

        Ok(Self {
            mode: UpstreamVerifyMode::VerifyFull,
            config: Arc::new(config),
            server_name,
        })
    }

    pub(crate) fn connector(&self) -> TlsConnector {
        TlsConnector::from(Arc::clone(&self.config))
    }

    pub(crate) fn server_name(&self) -> ServerName<'static> {
        self.server_name.clone()
    }

    pub(crate) fn pg_connector(&self) -> PgRustlsConnector {
        PgRustlsConnector {
            config: Arc::clone(&self.config),
            server_name: self.server_name.clone(),
        }
    }
}

/// Pre-parsed server TLS certificate chain and private key for client-facing TLS termination.
///
/// Equality compares the shared `Arc<ServerConfig>` handle identity.
#[cfg(feature = "tls")]
#[derive(Clone)]
pub struct VerifiedServerTls {
    config: Arc<ServerConfig>,
}

#[cfg(feature = "tls")]
impl fmt::Debug for VerifiedServerTls {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("VerifiedServerTls").finish_non_exhaustive()
    }
}

#[cfg(feature = "tls")]
impl PartialEq for VerifiedServerTls {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.config, &other.config)
    }
}

#[cfg(feature = "tls")]
impl Eq for VerifiedServerTls {}

#[cfg(feature = "tls")]
impl VerifiedServerTls {
    /// Loads and validates a PEM-encoded certificate chain and matching private key from disk.
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if either file cannot be read, parsed, or paired into a valid
    /// `rustls::ServerConfig`.
    pub fn from_pem_files(cert_path: &Path, key_path: &Path) -> Result<Self, TlsError> {
        let cert_pem = read_pem_file(cert_path)?;
        let key_pem = read_pem_file(key_path)?;

        Self::from_pem_bytes(&cert_pem, &key_pem)
    }

    /// Parses and validates a PEM-encoded certificate chain and matching private key from bytes.
    ///
    /// # Errors
    ///
    /// Returns [`TlsError`] if either PEM is malformed, empty, or rejected by `rustls`.
    pub fn from_pem_bytes(cert_pem: &[u8], key_pem: &[u8]) -> Result<Self, TlsError> {
        let certs = parse_cert_chain(cert_pem)?;
        let key = parse_private_key(key_pem)?;
        let provider = ring_provider();
        let config = ServerConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(map_rustls_build_error)?
            .with_no_client_auth()
            .with_single_cert(certs, key)
            .map_err(map_rustls_build_error)?;

        Ok(Self {
            config: Arc::new(config),
        })
    }

    pub(crate) fn acceptor(&self) -> TlsAcceptor {
        TlsAcceptor::from(Arc::clone(&self.config))
    }
}

#[cfg(feature = "tls")]
#[allow(deprecated)] // Pin `ring` explicitly to avoid pulling `aws-lc-rs` C/assembly deps.
fn ring_provider() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

#[cfg(feature = "tls")]
fn map_rustls_build_error(err: RustlsError) -> TlsError {
    TlsError::BuildConfig {
        detail: err.to_string(),
    }
}

#[cfg(feature = "tls")]
fn parse_server_name(host: &str) -> Result<ServerName<'static>, TlsError> {
    let trimmed = host
        .strip_prefix('[')
        .and_then(|s| s.strip_suffix(']'))
        .unwrap_or(host);

    ServerName::try_from(trimmed.to_owned()).map_err(|err| TlsError::InvalidServerName {
        host: host.to_owned(),
        reason: err.to_string(),
    })
}

#[cfg(feature = "tls")]
fn read_pem_file(path: &Path) -> Result<Vec<u8>, TlsError> {
    fs::read(path).map_err(|source| TlsError::ReadPem {
        path: path.to_path_buf(),
        source,
    })
}

#[cfg(feature = "tls")]
fn parse_cert_chain(pem: &[u8]) -> Result<Vec<CertificateDer<'static>>, TlsError> {
    let mut certs = Vec::new();

    for entry in CertificateDer::pem_slice_iter(pem) {
        let cert = entry.map_err(|err| TlsError::ParseCerts {
            detail: err.to_string(),
        })?;
        certs.push(cert);
    }

    if certs.is_empty() {
        return Err(TlsError::NoCertificates);
    }

    Ok(certs)
}

#[cfg(feature = "tls")]
fn parse_private_key(pem: &[u8]) -> Result<PrivateKeyDer<'static>, TlsError> {
    PrivateKeyDer::from_pem_slice(pem).map_err(|err| match err {
        rustls_pki_types::pem::Error::NoItemsFound => TlsError::NoPrivateKey,
        other => TlsError::ParsePrivateKey {
            detail: other.to_string(),
        },
    })
}

#[cfg(feature = "tls")]
fn load_pem_roots(pem: &[u8]) -> Result<RootCertStore, TlsError> {
    let certs = parse_cert_chain(pem)?;
    let mut roots = RootCertStore::empty();
    let (added, _ignored) = roots.add_parsable_certificates(certs);

    if added == 0 {
        return Err(TlsError::ParseCerts {
            detail: "no valid CA certificates found in PEM".to_owned(),
        });
    }

    Ok(roots)
}

#[cfg(feature = "tls")]
fn load_system_roots() -> Result<RootCertStore, TlsError> {
    let result = rustls_native_certs::load_native_certs();
    let mut roots = RootCertStore::empty();
    let (added, _ignored) = roots.add_parsable_certificates(result.certs);

    if added == 0 {
        let detail = if result.errors.is_empty() {
            "platform store returned no usable certificates".to_owned()
        } else {
            result
                .errors
                .into_iter()
                .map(|err| err.to_string())
                .collect::<Vec<_>>()
                .join("; ")
        };

        return Err(TlsError::NativeCerts { detail });
    }

    Ok(roots)
}

/// Server certificate verifier accepting any certificate while still verifying TLS handshake
/// signatures via the explicit `ring` provider (used solely for [`UpstreamTls::require`]).
#[cfg(feature = "tls")]
#[derive(Debug)]
struct NoCertVerifier {
    provider: Arc<CryptoProvider>,
}

#[cfg(feature = "tls")]
impl NoCertVerifier {
    const fn new(provider: Arc<CryptoProvider>) -> Self {
        Self { provider }
    }
}

#[cfg(feature = "tls")]
impl ServerCertVerifier for NoCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Server certificate verifier validating the certificate chain against a [`RootCertStore`]
/// without matching hostnames or IP SANs (used for `verify-ca` upstream TLS constructors).
#[cfg(feature = "tls")]
#[derive(Debug)]
struct CaOnlyVerifier {
    roots: Arc<RootCertStore>,
    provider: Arc<CryptoProvider>,
}

#[cfg(feature = "tls")]
impl CaOnlyVerifier {
    const fn new(roots: Arc<RootCertStore>, provider: Arc<CryptoProvider>) -> Self {
        Self { roots, provider }
    }
}

#[cfg(feature = "tls")]
impl ServerCertVerifier for CaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, RustlsError> {
        let cert = ParsedCertificate::try_from(end_entity)?;

        rustls::client::verify_server_cert_signed_by_trust_anchor(
            &cert,
            &self.roots,
            intermediates,
            now,
            self.provider.signature_verification_algorithms.all,
        )?;

        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, RustlsError> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// `tokio-postgres` TLS connector backed directly by `tokio-rustls` without extra crates.
#[cfg(feature = "tls")]
#[derive(Clone)]
pub(crate) struct PgRustlsConnector {
    config: Arc<ClientConfig>,
    server_name: ServerName<'static>,
}

#[cfg(feature = "tls")]
impl<S> pg_tls::MakeTlsConnect<S> for PgRustlsConnector
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgRustlsStream<S>;
    type TlsConnect = PgRustlsConnect;
    type Error = TlsError;

    fn make_tls_connect(&mut self, _domain: &str) -> Result<Self::TlsConnect, Self::Error> {
        Ok(PgRustlsConnect {
            connector: TlsConnector::from(Arc::clone(&self.config)),
            server_name: self.server_name.clone(),
        })
    }
}

/// Per-connection `tokio-postgres` TLS handshake adapter backed by `tokio-rustls`.
#[cfg(feature = "tls")]
pub(crate) struct PgRustlsConnect {
    connector: TlsConnector,
    server_name: ServerName<'static>,
}

#[cfg(feature = "tls")]
impl<S> pg_tls::TlsConnect<S> for PgRustlsConnect
where
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
{
    type Stream = PgRustlsStream<S>;
    type Error = TlsError;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Stream, Self::Error>> + Send>>;

    fn connect(self, stream: S) -> Self::Future {
        Box::pin(async move {
            let tls_stream = self
                .connector
                .connect(self.server_name, stream)
                .await
                .map_err(TlsError::Handshake)?;

            Ok(PgRustlsStream(tls_stream))
        })
    }
}

/// `tokio-postgres` stream wrapper reporting no `tls-server-end-point` channel binding.
#[cfg(feature = "tls")]
pub(crate) struct PgRustlsStream<S>(ClientTlsStream<S>);

#[cfg(feature = "tls")]
impl<S> pg_tls::TlsStream for PgRustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn channel_binding(&self) -> pg_tls::ChannelBinding {
        // Channel binding (SCRAM-SHA-256-PLUS) is outside pgsim's proxy boundary.
        pg_tls::ChannelBinding::none()
    }
}

#[cfg(feature = "tls")]
impl<S> AsyncRead for PgRustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_read(cx, buf)
    }
}

#[cfg(feature = "tls")]
impl<S> AsyncWrite for PgRustlsStream<S>
where
    S: AsyncRead + AsyncWrite + Unpin,
{
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().0).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().0).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_tls_policy_is_plaintext() {
        let policy = TlsPolicy::default();
        assert!(!policy.upstream.is_enabled());
        assert_eq!(policy.client.ssl_policy(), handshake::SslPolicy::Decline);
    }

    #[cfg(feature = "tls")]
    #[test]
    fn invalid_pem_and_server_name_fail_cleanly() {
        assert!(matches!(
            UpstreamTls::require("not a valid host!"),
            Err(TlsError::InvalidServerName { .. })
        ));
        assert!(matches!(
            UpstreamTls::verify_full_pem_bytes("localhost", b""),
            Err(TlsError::NoCertificates)
        ));
        assert!(matches!(
            UpstreamTls::verify_ca_pem_bytes("localhost", b""),
            Err(TlsError::NoCertificates)
        ));
        assert!(matches!(
            VerifiedServerTls::from_pem_bytes(b"", b""),
            Err(TlsError::NoCertificates)
        ));
        assert!(matches!(
            VerifiedServerTls::from_pem_bytes(include_bytes!("../tests/fixtures/leaf.pem"), b""),
            Err(TlsError::NoPrivateKey)
        ));
    }

    #[cfg(feature = "tls")]
    #[test]
    fn upstream_tls_constructors_bind_matching_verify_mode() {
        let ca_pem = include_bytes!("../tests/fixtures/ca.pem");
        let req = UpstreamTls::require("localhost").unwrap();
        let verify_ca = UpstreamTls::verify_ca_pem_bytes("localhost", ca_pem).unwrap();
        let verify_full = UpstreamTls::verify_full_pem_bytes("localhost", ca_pem).unwrap();

        assert_eq!(req.client_tls().unwrap().mode, UpstreamVerifyMode::Require);
        assert_eq!(
            verify_ca.client_tls().unwrap().mode,
            UpstreamVerifyMode::VerifyCa
        );
        assert_eq!(
            verify_full.client_tls().unwrap().mode,
            UpstreamVerifyMode::VerifyFull
        );
    }
}
