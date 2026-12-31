//! PostgreSQL authentication challenge views and SASL mechanism lists.

use crate::{error, wire};

/// Authentication code: authentication succeeded (`AuthenticationOk`).
pub const AUTH_OK: u32 = 0;

/// Authentication code: clear-text password required (`AuthenticationCleartextPassword`).
pub const AUTH_CLEARTEXT_PASSWORD: u32 = 3;

/// Authentication code: MD5-hashed password required (`AuthenticationMD5Password`).
pub const AUTH_MD5_PASSWORD: u32 = 5;

/// Authentication code: SASL authentication required (`AuthenticationSASL`).
pub const AUTH_SASL: u32 = 10;

/// Authentication code: SASL challenge data (`AuthenticationSASLContinue`).
pub const AUTH_SASL_CONTINUE: u32 = 11;

/// Authentication code: SASL completed (`AuthenticationSASLFinal`).
pub const AUTH_SASL_FINAL: u32 = 12;

/// Byte size of the salt carried by `AuthenticationMD5Password`.
pub const AUTH_MD5_SALT_LEN: usize = 4;

/// SASL mechanism name for SCRAM-SHA-256 with TLS channel binding (RFC 5802, RFC 5929).
pub const SASL_SCRAM_SHA_256_PLUS: &str = "SCRAM-SHA-256-PLUS";

/// Validated zero-copy list of SASL mechanism names from `AuthenticationSASL`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SaslMechanisms<'a>(&'a [u8]);

impl<'a> SaslMechanisms<'a> {
    pub(crate) fn parse(bytes: &'a [u8]) -> Result<Self, error::WireError> {
        let mut reader = wire::WireReader::new(bytes);
        let mut saw_terminator = false;

        while let Some(&first) = reader.remaining().first() {
            if first == 0 {
                if reader.remaining().len() != 1 {
                    return Err(error::WireError::InvalidPayload {
                        message: error::WireMessageKind::AuthenticationSasl,
                        reason: error::PayloadViolation::TrailingBytesAfterTerminator,
                    });
                }

                saw_terminator = true;
                break;
            }

            let _mech = reader.read_cstr()?;
        }

        if !saw_terminator {
            return Err(error::WireError::MissingNullTerminator);
        }

        Ok(Self(bytes))
    }

    /// Iterates over advertised SASL mechanism names in wire order without allocating.
    #[must_use]
    pub fn iter(&self) -> SaslMechanismsIter<'a> {
        SaslMechanismsIter {
            reader: wire::WireReader::new(self.0),
        }
    }

    /// Returns `true` if `SCRAM-SHA-256-PLUS` is advertised.
    #[must_use]
    pub fn offers_scram_sha_256_plus(&self) -> bool {
        self.iter().any(|m| m == SASL_SCRAM_SHA_256_PLUS)
    }
}

impl<'a> IntoIterator for SaslMechanisms<'a> {
    type Item = &'a str;
    type IntoIter = SaslMechanismsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &SaslMechanisms<'a> {
    type Item = &'a str;
    type IntoIter = SaslMechanismsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over validated SASL mechanism names in [`SaslMechanisms`].
#[derive(Debug, Clone)]
pub struct SaslMechanismsIter<'a> {
    reader: wire::WireReader<'a>,
}

impl<'a> Iterator for SaslMechanismsIter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        let first = *self.reader.remaining().first()?;
        if first == 0 {
            return None;
        }

        self.reader.read_cstr().ok().map(wire::WireStr::as_str)
    }
}

/// Authentication challenge variant carried by [`super::BackendView::Authentication`] (`'R'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Authentication<'a> {
    /// `AuthenticationOk` (code `0`).
    Ok,
    /// `AuthenticationCleartextPassword` (code `3`).
    CleartextPassword,
    /// `AuthenticationMD5Password` (code `5`).
    Md5Password {
        /// 4-byte random salt sent by the server.
        salt: [u8; AUTH_MD5_SALT_LEN],
    },
    /// `AuthenticationSASL` (code `10`).
    Sasl(SaslMechanisms<'a>),
    /// `AuthenticationSASLContinue` (code `11`).
    SaslContinue(&'a [u8]),
    /// `AuthenticationSASLFinal` (code `12`).
    SaslFinal(&'a [u8]),
    /// Any other authentication sub-code preserved verbatim.
    Other {
        /// 32-bit authentication code.
        code: u32,
        /// Remaining payload bytes after the 4-byte code.
        payload: &'a [u8],
    },
}

impl<'a> Authentication<'a> {
    pub(crate) fn decode(reader: &mut wire::WireReader<'a>) -> Result<Self, error::WireError> {
        let code = reader.read_u32(error::WireMessageKind::Authentication)?;

        match code {
            AUTH_OK => {
                reader.ensure_eof(error::WireMessageKind::AuthenticationOk)?;

                Ok(Self::Ok)
            }
            AUTH_CLEARTEXT_PASSWORD => {
                reader.ensure_eof(error::WireMessageKind::AuthenticationCleartextPassword)?;

                Ok(Self::CleartextPassword)
            }
            AUTH_MD5_PASSWORD => {
                let salt_bytes = reader.read_exact(
                    AUTH_MD5_SALT_LEN,
                    error::WireMessageKind::AuthenticationMd5Password,
                )?;
                reader.ensure_eof(error::WireMessageKind::AuthenticationMd5Password)?;

                Ok(Self::Md5Password {
                    salt: [salt_bytes[0], salt_bytes[1], salt_bytes[2], salt_bytes[3]],
                })
            }
            AUTH_SASL => SaslMechanisms::parse(reader.remaining()).map(Self::Sasl),
            AUTH_SASL_CONTINUE => Ok(Self::SaslContinue(reader.remaining())),
            AUTH_SASL_FINAL => Ok(Self::SaslFinal(reader.remaining())),
            other => Ok(Self::Other {
                code: other,
                payload: reader.remaining(),
            }),
        }
    }
}
