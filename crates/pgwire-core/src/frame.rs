//! Low-level PostgreSQL v3.0/v3.2 frames, startup packets, and SSL/GSS negotiation types.
//!
//! Frame layouts follow <https://www.postgresql.org/docs/current/protocol-message-formats.html>
//! and PostgreSQL 17/18 direct TLS and protocol v3.2 cancel-key extensions.

use std::collections::BTreeMap;

use bytes::{BufMut, Bytes, BytesMut};

use crate::{cancel, error, limits, version, wire};

/// Startup request code sent by clients initiating TLS negotiation (`SSLRequest`).
pub const SSL_REQUEST_CODE: u32 = 80_877_103;

/// Startup request code sent by clients initiating GSSAPI encryption (`GSSENCRequest`).
pub const GSSENC_REQUEST_CODE: u32 = 80_877_104;

/// Startup request code sent on a separate connection to cancel a running query (`CancelRequest`).
pub const CANCEL_REQUEST_CODE: u32 = 80_877_102;

/// First byte of a TLS `ClientHello` record, indicating PG 17+ `sslnegotiation=direct`.
pub const DIRECT_TLS_CLIENT_HELLO_BYTE: u8 = 0x16;

/// Single-byte server response accepting an `SSLRequest` or `GSSENCRequest`.
pub const SSL_RESPONSE_ACCEPT: u8 = b'S';

/// Single-byte server response declining an `SSLRequest` or `GSSENCRequest`.
pub const SSL_RESPONSE_DECLINE: u8 = b'N';

/// Byte size of the 32-bit length prefix in every PostgreSQL wire frame.
pub const LENGTH_FIELD_LEN: usize = 4;

/// Byte size of the untagged startup header (`Int32` length + `Int32` version/request code).
pub const STARTUP_HEADER_LEN: usize = 8;

/// Byte size of a tagged frame header (`Byte1` tag + `Int32` length).
pub const TAGGED_HEADER_LEN: usize = 5;

/// Byte size of the `CancelRequest` fixed header (`Int32` length + `Int32` code + `Int32` pid).
pub const CANCEL_REQUEST_HEADER_LEN: usize = 12;

/// Freezes the leading `len` bytes of `src` without promoting to shared storage when `src`
/// holds exactly one frame.
fn take_frozen(src: &mut BytesMut, len: usize) -> Bytes {
    if src.len() == len {
        std::mem::take(src).freeze()
    } else {
        src.split_to(len).freeze()
    }
}

/// Owned, validated tagged PostgreSQL v3 wire frame.
///
/// Guarantees a valid 5-byte tag+length header matching the remaining payload length.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RawFrame {
    raw: Bytes,
}

impl RawFrame {
    /// Validates the 5-byte tagged frame header in `src` without consuming or allocating bytes.
    ///
    /// Returns `Ok(Some(total_len))` when a complete frame (`1 + declared_length`) is buffered,
    /// or `Ok(None)` when `src` holds an incomplete but valid prefix.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::LengthTooSmall`], [`error::WireError::FrameTooLarge`], or
    /// [`error::WireError::LengthOverflow`] when the header violates `limits`.
    pub fn peek_frame_len(
        src: &[u8],
        limits: limits::FrameLimits,
    ) -> Result<Option<usize>, error::WireError> {
        if src.len() < TAGGED_HEADER_LEN {
            return Ok(None);
        }

        let length = u32::from_be_bytes([src[1], src[2], src[3], src[4]]);
        let len_usize = usize::try_from(length).map_err(|_| error::WireError::LengthOverflow)?;
        if len_usize < limits::MIN_FRAME_BYTES {
            return Err(error::WireError::LengthTooSmall { length });
        }

        if len_usize > limits.max_frame_bytes.get() {
            return Err(error::WireError::FrameTooLarge {
                length: len_usize,
                limit: limits.max_frame_bytes.get(),
            });
        }

        let total_len = 1usize
            .checked_add(len_usize)
            .ok_or(error::WireError::LengthOverflow)?;
        if src.len() < total_len {
            return Ok(None);
        }

        Ok(Some(total_len))
    }

    /// Decodes one tagged PostgreSQL v3 frame from `src` with zero-copy slicing.
    ///
    /// Validates the 4-byte length prefix (`>= 4`, `<= limits.max_frame_bytes`, and overflow-safe
    /// `1 + length`) on just the 5-byte header before waiting for body bytes.
    ///
    /// Returns `Ok(None)` when `src` holds an incomplete but valid prefix.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::LengthTooSmall`], [`error::WireError::FrameTooLarge`], or
    /// [`error::WireError::LengthOverflow`] when the header violates bounds.
    pub fn decode(
        src: &mut BytesMut,
        limits: limits::FrameLimits,
    ) -> Result<Option<Self>, error::WireError> {
        let Some(total_len) = Self::peek_frame_len(src, limits)? else {
            return Ok(None);
        };

        let raw = take_frozen(src, total_len);

        Ok(Some(Self { raw }))
    }

    /// Constructs a [`RawFrame`] from `tag` and `payload`, enforcing `limits.max_frame_bytes`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::FrameTooLarge`] or [`error::WireError::LengthOverflow`] if
    /// `4 + payload.len()` exceeds `limits.max_frame_bytes` or `u32::MAX`.
    pub fn from_payload(
        tag: u8,
        payload: impl AsRef<[u8]>,
        limits: limits::FrameLimits,
    ) -> Result<Self, error::WireError> {
        let payload = payload.as_ref();
        let len_u32 = limits
            .max_frame_bytes
            .checked_frame_len(LENGTH_FIELD_LEN, payload.len())?;
        let total_len = 1usize
            .checked_add(len_u32 as usize)
            .ok_or(error::WireError::LengthOverflow)?;

        let mut buf = BytesMut::with_capacity(total_len);
        wire::WireWriter::new(&mut buf, limits.max_frame_bytes).write_tagged(
            tag,
            payload.len(),
            |w| w.put_slice(payload),
        )?;

        Ok(Self { raw: buf.freeze() })
    }

    /// Returns the leading 1-byte message type tag.
    #[must_use]
    pub fn tag(&self) -> u8 {
        self.raw.first().copied().unwrap_or(0)
    }

    /// Returns the message payload excluding the 5-byte tag+length header.
    #[must_use]
    pub fn payload(&self) -> &[u8] {
        self.raw.get(TAGGED_HEADER_LEN..).unwrap_or(&[])
    }

    /// Returns a zero-copy owned [`Bytes`] slice of the payload.
    #[must_use]
    pub fn payload_bytes(&self) -> Bytes {
        self.raw.slice(TAGGED_HEADER_LEN..)
    }

    /// Returns the complete wire frame including the 5-byte tag+length header.
    #[must_use]
    pub fn as_wire_bytes(&self) -> &[u8] {
        &self.raw
    }

    /// Consumes the frame and returns the complete wire bytes.
    #[must_use]
    pub fn into_wire_bytes(self) -> Bytes {
        self.raw
    }
}

impl wire::Encode for RawFrame {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        let len_usize = self.raw.len().saturating_sub(1);
        limits.max_frame_bytes.check_len(len_usize)?;
        dst.put_slice(&self.raw);

        Ok(())
    }
}

/// Single-byte server reply to `SSLRequest` or `GSSENCRequest`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum SslResponse {
    /// `'S'`: server accepts TLS / GSSAPI negotiation.
    Accept,
    /// `'N'`: server declines TLS / GSSAPI negotiation.
    Decline,
}

impl SslResponse {
    /// Encodes the response as its single wire byte (`b'S'` or `b'N'`).
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Accept => SSL_RESPONSE_ACCEPT,
            Self::Decline => SSL_RESPONSE_DECLINE,
        }
    }

    /// Decodes a single-byte server response (`b'S'` or `b'N'`).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidSslResponse`] for any other byte.
    pub const fn from_byte(byte: u8) -> Result<Self, error::WireError> {
        match byte {
            SSL_RESPONSE_ACCEPT => Ok(Self::Accept),
            SSL_RESPONSE_DECLINE => Ok(Self::Decline),
            other => Err(error::WireError::InvalidSslResponse(other)),
        }
    }
}

impl TryFrom<u8> for SslResponse {
    type Error = error::WireError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_byte(value)
    }
}

impl From<SslResponse> for u8 {
    fn from(value: SslResponse) -> Self {
        value.to_byte()
    }
}

impl wire::Encode for SslResponse {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        _limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        dst.put_u8(self.to_byte());

        Ok(())
    }
}

/// Encoder for an untagged `SSLRequest` startup frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct SslRequest;

impl wire::Encode for SslRequest {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        wire::WireWriter::new(dst, limits.max_frame_bytes).write_untagged(
            SSL_REQUEST_CODE,
            0,
            |_| {},
        )
    }
}

/// Encoder for an untagged `GSSENCRequest` startup frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct GssEncRequest;

impl wire::Encode for GssEncRequest {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        wire::WireWriter::new(dst, limits.max_frame_bytes).write_untagged(
            GSSENC_REQUEST_CODE,
            0,
            |_| {},
        )
    }
}

/// Validated zero-copy view over the NUL-separated key/value pairs in a `StartupMessage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct StartupParams<'a>(&'a [u8]);

impl<'a> StartupParams<'a> {
    pub(crate) fn parse(bytes: &'a [u8]) -> Result<Self, error::WireError> {
        let mut reader = wire::WireReader::new(bytes);
        let mut saw_terminator = false;

        while let Some(&first) = reader.remaining().first() {
            if first == 0 {
                if reader.remaining().len() != 1 {
                    return Err(error::WireError::InvalidPayload {
                        message: error::WireMessageKind::StartupMessage,
                        reason: error::PayloadViolation::TrailingBytesAfterTerminator,
                    });
                }

                saw_terminator = true;
                break;
            }

            let _key = reader.read_cstr()?;
            let _value = reader.read_cstr()?;
        }

        if !saw_terminator {
            return Err(error::WireError::MissingNullTerminator);
        }

        Ok(Self(bytes))
    }

    /// Iterates over `(key, value)` pairs in wire order without allocating.
    #[must_use]
    pub fn iter(&self) -> StartupParamsIter<'a> {
        StartupParamsIter {
            reader: wire::WireReader::new(self.0),
        }
    }

    /// Returns the last parameter value matching `key`, if present.
    ///
    /// Uses last-wins semantics matching PostgreSQL startup processing and
    /// [`Self::to_btree_map`].
    #[must_use]
    pub fn get(&self, key: &str) -> Option<&'a str> {
        self.iter()
            .filter(|(k, _)| *k == key)
            .map(|(_, v)| v)
            .last()
    }

    /// Returns the `application_name` parameter, if present.
    #[must_use]
    pub fn application_name(&self) -> Option<&'a str> {
        self.get("application_name")
    }

    /// Returns the `user` parameter, if present.
    #[must_use]
    pub fn user(&self) -> Option<&'a str> {
        self.get("user")
    }

    /// Returns the `database` parameter, if present.
    #[must_use]
    pub fn database(&self) -> Option<&'a str> {
        self.get("database")
    }

    /// Copies all parameter pairs into a deterministic [`BTreeMap`].
    #[must_use]
    pub fn to_btree_map(&self) -> BTreeMap<String, String> {
        self.iter()
            .map(|(k, v)| (k.to_owned(), v.to_owned()))
            .collect()
    }
}

impl<'a> IntoIterator for StartupParams<'a> {
    type Item = (&'a str, &'a str);
    type IntoIter = StartupParamsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &StartupParams<'a> {
    type Item = (&'a str, &'a str);
    type IntoIter = StartupParamsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over validated `(key, value)` pairs within [`StartupParams`].
#[derive(Debug, Clone)]
pub struct StartupParamsIter<'a> {
    reader: wire::WireReader<'a>,
}

impl<'a> Iterator for StartupParamsIter<'a> {
    type Item = (&'a str, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        let first = *self.reader.remaining().first()?;
        if first == 0 {
            return None;
        }

        let key = self.reader.read_cstr().ok()?;
        let value = self.reader.read_cstr().ok()?;

        Some((key.as_str(), value.as_str()))
    }
}

/// Borrowed view over a validated [`StartupPacket`].
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum StartupView<'a> {
    /// Normal session `StartupMessage`.
    Startup {
        /// Raw 32-bit protocol version word (`(major << 16) | minor`).
        protocol_code: u32,
        /// Mapped major-3 protocol version family.
        version: version::ProtocolVersion,
        /// Validated zero-copy startup parameters.
        params: StartupParams<'a>,
    },
    /// `SSLRequest` probing TLS support.
    SslRequest,
    /// `GSSENCRequest` probing GSSAPI encryption support.
    GssEncRequest,
    /// Out-of-band `CancelRequest` sent on a dedicated connection.
    CancelRequest(cancel::CancelRequest),
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum StartupDescriptor {
    Startup {
        protocol_code: u32,
        version: version::ProtocolVersion,
    },
    SslRequest,
    GssEncRequest,
    CancelRequest(cancel::CancelRequest),
}

/// Owned, validated untagged initial frame sent by a PostgreSQL client before authentication.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupPacket {
    raw: Bytes,
    descriptor: StartupDescriptor,
}

impl StartupPacket {
    /// Validates the untagged startup header in `src` without consuming or allocating bytes.
    ///
    /// Checks for PostgreSQL 17+ direct TLS (`0x16`) before reading the 4-byte length prefix so a
    /// `ClientHello` is rejected immediately without waiting for more bytes.
    ///
    /// Returns `Ok(Some(len))` when a complete startup packet is buffered, or `Ok(None)` when
    /// `src` holds an incomplete but valid prefix.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::DirectTlsUnsupported`], [`error::WireError::LengthTooSmall`],
    /// [`error::WireError::FrameTooLarge`], [`error::WireError::InvalidStartupFrame`], or
    /// [`error::WireError::LengthOverflow`] when the header violates bounds.
    pub fn peek_packet_len(
        src: &[u8],
        limits: limits::FrameLimits,
    ) -> Result<Option<usize>, error::WireError> {
        if src.is_empty() {
            return Ok(None);
        }

        if src[0] == DIRECT_TLS_CLIENT_HELLO_BYTE {
            return Err(error::WireError::DirectTlsUnsupported);
        }

        if src.len() < LENGTH_FIELD_LEN {
            return Ok(None);
        }

        let length = u32::from_be_bytes([src[0], src[1], src[2], src[3]]);
        let len_usize = usize::try_from(length).map_err(|_| error::WireError::LengthOverflow)?;
        if len_usize < limits::MIN_FRAME_BYTES {
            return Err(error::WireError::LengthTooSmall { length });
        }

        if len_usize > limits.max_frame_bytes.get() {
            return Err(error::WireError::FrameTooLarge {
                length: len_usize,
                limit: limits.max_frame_bytes.get(),
            });
        }

        if len_usize < STARTUP_HEADER_LEN {
            return Err(error::WireError::InvalidStartupFrame {
                code: 0,
                length: len_usize,
            });
        }

        if src.len() < len_usize {
            return Ok(None);
        }

        Ok(Some(len_usize))
    }

    /// Decodes one untagged startup-phase frame from `src` without allocating before header checks.
    ///
    /// Checks for PostgreSQL 17+ direct TLS (`0x16`) before reading the 4-byte length prefix so a
    /// `ClientHello` is rejected immediately without waiting for more bytes.
    ///
    /// Returns `Ok(None)` when `src` holds an incomplete but valid prefix.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if direct TLS is detected, the declared length violates
    /// bounds, the startup code is unsupported, or parameter pairs are malformed or non-UTF-8.
    pub fn decode(
        src: &mut BytesMut,
        limits: limits::FrameLimits,
    ) -> Result<Option<Self>, error::WireError> {
        let Some(len_usize) = Self::peek_packet_len(src, limits)? else {
            return Ok(None);
        };

        let code = u32::from_be_bytes([src[4], src[5], src[6], src[7]]);
        match code {
            SSL_REQUEST_CODE => {
                if len_usize != STARTUP_HEADER_LEN {
                    return Err(error::WireError::InvalidStartupFrame {
                        code,
                        length: len_usize,
                    });
                }

                let raw = take_frozen(src, len_usize);

                Ok(Some(Self {
                    raw,
                    descriptor: StartupDescriptor::SslRequest,
                }))
            }
            GSSENC_REQUEST_CODE => {
                if len_usize != STARTUP_HEADER_LEN {
                    return Err(error::WireError::InvalidStartupFrame {
                        code,
                        length: len_usize,
                    });
                }

                let raw = take_frozen(src, len_usize);

                Ok(Some(Self {
                    raw,
                    descriptor: StartupDescriptor::GssEncRequest,
                }))
            }
            CANCEL_REQUEST_CODE => {
                if len_usize < CANCEL_REQUEST_HEADER_LEN {
                    return Err(error::WireError::InvalidStartupFrame {
                        code,
                        length: len_usize,
                    });
                }

                let pid = i32::from_be_bytes([src[8], src[9], src[10], src[11]]);
                let key_len = len_usize - CANCEL_REQUEST_HEADER_LEN;
                if !(cancel::MIN_CANCEL_KEY_LEN_V3_2..=cancel::MAX_CANCEL_KEY_LEN_V3_2)
                    .contains(&key_len)
                {
                    return Err(error::WireError::InvalidCancelRequestKeyLength { len: key_len });
                }

                let raw = take_frozen(src, len_usize);
                let secret = cancel::CancelKey::from_validated_request(
                    raw.slice(CANCEL_REQUEST_HEADER_LEN..),
                );

                Ok(Some(Self {
                    raw,
                    descriptor: StartupDescriptor::CancelRequest(cancel::CancelRequest {
                        pid: cancel::BackendPid(pid),
                        secret,
                    }),
                }))
            }
            protocol_code => {
                let version = version::ProtocolVersion::from_wire_code(protocol_code)?;
                StartupParams::parse(&src[STARTUP_HEADER_LEN..len_usize])?;
                let raw = take_frozen(src, len_usize);

                Ok(Some(Self {
                    raw,
                    descriptor: StartupDescriptor::Startup {
                        protocol_code,
                        version,
                    },
                }))
            }
        }
    }

    /// Returns a zero-copy typed view over the validated startup packet.
    #[must_use]
    pub fn as_view(&self) -> StartupView<'_> {
        match &self.descriptor {
            StartupDescriptor::SslRequest => StartupView::SslRequest,
            StartupDescriptor::GssEncRequest => StartupView::GssEncRequest,
            StartupDescriptor::CancelRequest(req) => StartupView::CancelRequest(req.clone()),
            StartupDescriptor::Startup {
                protocol_code,
                version,
            } => StartupView::Startup {
                protocol_code: *protocol_code,
                version: *version,
                params: StartupParams(self.raw.get(STARTUP_HEADER_LEN..).unwrap_or(&[])),
            },
        }
    }

    /// Returns the complete raw wire bytes of the startup packet.
    #[must_use]
    pub fn as_wire_bytes(&self) -> &[u8] {
        &self.raw
    }
}

impl wire::Encode for StartupPacket {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        limits.max_frame_bytes.check_len(self.raw.len())?;
        dst.put_slice(&self.raw);

        Ok(())
    }
}

/// Owned builder for a client `StartupMessage`.
///
/// This type intentionally acts as a raw / negative-testing builder: [`Self::new`] and
/// [`Self::with_raw_code`] accept unvalidated strings and arbitrary 32-bit version words so
/// callers can construct malformed frames for negative tests. [`wire::Encode::encode`] validates
/// that all keys and values are NUL-free and that the encoded length fits within
/// [`limits::FrameLimits`] before writing any bytes to `dst`; [`Self::version`] validates the
/// major version word.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartupMessage {
    protocol_code: u32,
    parameters: BTreeMap<String, String>,
}

impl StartupMessage {
    /// Constructs a [`StartupMessage`] for a known [`version::ProtocolVersion`].
    pub fn new<I, K, V>(version: version::ProtocolVersion, params: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        Self::with_raw_code(version.code(), params)
    }

    /// Constructs a [`StartupMessage`] with an explicit 32-bit protocol version word.
    pub fn with_raw_code<I, K, V>(protocol_code: u32, params: I) -> Self
    where
        I: IntoIterator<Item = (K, V)>,
        K: Into<String>,
        V: Into<String>,
    {
        let parameters = params
            .into_iter()
            .map(|(k, v)| (k.into(), v.into()))
            .collect();

        Self {
            protocol_code,
            parameters,
        }
    }

    /// Returns the raw 32-bit protocol version word.
    #[must_use]
    pub const fn protocol_code(&self) -> u32 {
        self.protocol_code
    }

    /// Maps the raw protocol version word into its supported major-3 family.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::UnsupportedProtocolVersion`] if the major version is not `3`.
    pub const fn version(&self) -> Result<version::ProtocolVersion, error::WireError> {
        version::ProtocolVersion::from_wire_code(self.protocol_code)
    }

    /// Returns the startup parameters in deterministic key order.
    #[must_use]
    pub const fn parameters(&self) -> &BTreeMap<String, String> {
        &self.parameters
    }
}

impl wire::Encode for StartupMessage {
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError> {
        let mut pairs = Vec::with_capacity(self.parameters.len());
        let mut body_len = 1usize;

        for (k, v) in &self.parameters {
            let key = wire::WireStr::new(k)?;
            let val = wire::WireStr::new(v)?;

            body_len = body_len
                .checked_add(key.as_str().len())
                .and_then(|n| n.checked_add(1))
                .and_then(|n| n.checked_add(val.as_str().len()))
                .and_then(|n| n.checked_add(1))
                .ok_or(error::WireError::LengthOverflow)?;
            pairs.push((key, val));
        }

        wire::WireWriter::new(dst, limits.max_frame_bytes).write_untagged(
            self.protocol_code,
            body_len,
            |w| {
                for (key, val) in pairs {
                    w.put_cstr(key);
                    w.put_cstr(val);
                }

                w.put_u8(0);
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    type PeekCase<'a> = (&'a [u8], Result<Option<usize>, error::WireError>);

    #[test]
    fn peek_frame_len_matches_decode_across_boundaries() {
        let lim = limits::FrameLimits::new(
            limits::MaxFrameBytes::new(16).unwrap(),
            limits::MaxPipelineDepth::DEFAULT,
        );

        let cases: &[PeekCase<'_>] = &[
            (&[], Ok(None)),
            (&[b'Q', 0, 0, 0], Ok(None)),
            (
                &[b'Q', 0, 0, 0, 3],
                Err(error::WireError::LengthTooSmall { length: 3 }),
            ),
            (&[b'Q', 0, 0, 0, 4], Ok(Some(5))),
            (&[b'Q', 0, 0, 0, 5], Ok(None)),
            (&[b'Q', 0, 0, 0, 5, 0], Ok(Some(6))),
            (
                &[b'Q', 0, 0, 0, 17],
                Err(error::WireError::FrameTooLarge {
                    length: 17,
                    limit: 16,
                }),
            ),
        ];

        for &(bytes, ref expected) in cases {
            assert_eq!(RawFrame::peek_frame_len(bytes, lim), *expected);
            let mut buf = BytesMut::from(bytes);
            let decoded = RawFrame::decode(&mut buf, lim);
            match expected {
                Ok(Some(len)) => assert_eq!(decoded.unwrap().unwrap().as_wire_bytes().len(), *len),
                Ok(None) => assert_eq!(decoded, Ok(None)),
                Err(err) => assert_eq!(decoded, Err(err.clone())),
            }
        }
    }

    #[test]
    fn peek_packet_len_matches_decode_across_boundaries() {
        let lim = limits::FrameLimits::new(
            limits::MaxFrameBytes::new(16).unwrap(),
            limits::MaxPipelineDepth::DEFAULT,
        );

        let ssl_req = [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f];
        let cases: &[PeekCase<'_>] = &[
            (&[], Ok(None)),
            (
                &[DIRECT_TLS_CLIENT_HELLO_BYTE],
                Err(error::WireError::DirectTlsUnsupported),
            ),
            (&[0, 0, 0], Ok(None)),
            (
                &[0, 0, 0, 3],
                Err(error::WireError::LengthTooSmall { length: 3 }),
            ),
            (
                &[0, 0, 0, 7],
                Err(error::WireError::InvalidStartupFrame { code: 0, length: 7 }),
            ),
            (
                &[0, 0, 0, 17],
                Err(error::WireError::FrameTooLarge {
                    length: 17,
                    limit: 16,
                }),
            ),
            (&[0, 0, 0, 8], Ok(None)),
            (&ssl_req, Ok(Some(8))),
        ];

        for &(bytes, ref expected) in cases {
            assert_eq!(StartupPacket::peek_packet_len(bytes, lim), *expected);
            let mut buf = BytesMut::from(bytes);
            let decoded = StartupPacket::decode(&mut buf, lim);
            match expected {
                Ok(Some(len)) => assert_eq!(decoded.unwrap().unwrap().as_wire_bytes().len(), *len),
                Ok(None) => assert_eq!(decoded, Ok(None)),
                Err(err) => assert_eq!(decoded, Err(err.clone())),
            }
        }
    }

    #[test]
    fn startup_params_get_uses_last_wins_matching_to_btree_map() {
        let mut raw = BytesMut::new();
        for (k, v) in [
            ("application_name", "first-app"),
            ("user", "first-user"),
            ("database", "first-db"),
            ("application_name", "second-app"),
            ("user", "second-user"),
            ("database", "second-db"),
            ("custom", "only-value"),
        ] {
            raw.extend_from_slice(k.as_bytes());
            raw.put_u8(0);
            raw.extend_from_slice(v.as_bytes());
            raw.put_u8(0);
        }
        raw.put_u8(0);

        let params = StartupParams::parse(&raw).unwrap();
        let map = params.to_btree_map();

        assert_eq!(params.application_name(), Some("second-app"));
        assert_eq!(params.user(), Some("second-user"));
        assert_eq!(params.database(), Some("second-db"));
        assert_eq!(
            params.get("application_name"),
            map.get("application_name").map(String::as_str)
        );
        assert_eq!(params.get("user"), map.get("user").map(String::as_str));
        assert_eq!(
            params.get("database"),
            map.get("database").map(String::as_str)
        );
        assert_eq!(params.get("custom"), map.get("custom").map(String::as_str));
        assert_eq!(params.get("missing"), None);
    }
}
