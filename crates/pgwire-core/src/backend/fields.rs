//! Zero-copy field lists for `ErrorResponse`, `NoticeResponse`, and `NegotiateProtocolVersion`.

use crate::{error, sqlstate, wire};

/// `ErrorResponse` / `NoticeResponse` field code: localized severity.
pub const ERROR_FIELD_SEVERITY: u8 = b'S';

/// `ErrorResponse` / `NoticeResponse` field code: non-localized severity.
pub const ERROR_FIELD_SEVERITY_NONLOCALIZED: u8 = b'V';

/// `ErrorResponse` / `NoticeResponse` field code: SQLSTATE code.
pub const ERROR_FIELD_CODE: u8 = b'C';

/// `ErrorResponse` / `NoticeResponse` field code: primary human-readable message.
pub const ERROR_FIELD_MESSAGE: u8 = b'M';

/// Validated zero-copy view over fields in an `ErrorResponse` (`'E'`) or `NoticeResponse` (`'N'`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ErrorFields<'a>(&'a [u8]);

impl<'a> ErrorFields<'a> {
    pub(crate) fn parse(
        bytes: &'a [u8],
        message: error::WireMessageKind,
    ) -> Result<Self, error::WireError> {
        let mut reader = wire::WireReader::new(bytes);
        let mut saw_terminator = false;

        while let Some(&code) = reader.remaining().first() {
            if code == 0 {
                if reader.remaining().len() != 1 {
                    return Err(error::WireError::InvalidPayload {
                        message,
                        reason: error::PayloadViolation::TrailingBytesAfterTerminator,
                    });
                }

                saw_terminator = true;
                break;
            }

            let _code = reader.read_u8(message)?;
            let _value = reader.read_cstr()?;
        }

        if !saw_terminator {
            return Err(error::WireError::MissingNullTerminator);
        }

        Ok(Self(bytes))
    }

    /// Iterates over `(field_code, value)` pairs in wire order without allocating.
    #[must_use]
    pub fn iter(&self) -> ErrorFieldsIter<'a> {
        ErrorFieldsIter {
            reader: wire::WireReader::new(self.0),
        }
    }

    /// Returns the first field value matching `code`.
    #[must_use]
    pub fn field(&self, code: u8) -> Option<&'a str> {
        self.iter().find(|(c, _)| *c == code).map(|(_, v)| v)
    }

    /// Returns the validated SQLSTATE code (`'C'`), if present and well-formed.
    #[must_use]
    pub fn sqlstate(&self) -> Option<sqlstate::SqlState> {
        self.field(ERROR_FIELD_CODE)
            .and_then(|s| sqlstate::SqlState::from_bytes(s.as_bytes()).ok())
    }

    /// Returns the primary human-readable message (`'M'`), if present.
    #[must_use]
    pub fn message(&self) -> Option<&'a str> {
        self.field(ERROR_FIELD_MESSAGE)
    }

    /// Returns the localized severity (`'S'`), falling back to non-localized severity (`'V'`).
    #[must_use]
    pub fn severity(&self) -> Option<&'a str> {
        self.field(ERROR_FIELD_SEVERITY)
            .or_else(|| self.field(ERROR_FIELD_SEVERITY_NONLOCALIZED))
    }

    /// Returns the non-localized severity (`'V'`), if present.
    #[must_use]
    pub fn severity_nonlocalized(&self) -> Option<&'a str> {
        self.field(ERROR_FIELD_SEVERITY_NONLOCALIZED)
    }
}

impl<'a> IntoIterator for ErrorFields<'a> {
    type Item = (u8, &'a str);
    type IntoIter = ErrorFieldsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &ErrorFields<'a> {
    type Item = (u8, &'a str);
    type IntoIter = ErrorFieldsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over validated `(field_code, value)` pairs in [`ErrorFields`].
#[derive(Debug, Clone)]
pub struct ErrorFieldsIter<'a> {
    reader: wire::WireReader<'a>,
}

impl<'a> Iterator for ErrorFieldsIter<'a> {
    type Item = (u8, &'a str);

    fn next(&mut self) -> Option<Self::Item> {
        let first = *self.reader.remaining().first()?;
        if first == 0 {
            return None;
        }

        let code = self
            .reader
            .read_u8(error::WireMessageKind::ErrorFields)
            .ok()?;
        let value = self.reader.read_cstr().ok()?;

        Some((code, value.as_str()))
    }
}

/// Validated zero-copy list of unrecognized startup options from `NegotiateProtocolVersion`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct UnrecognizedOptions<'a> {
    bytes: &'a [u8],
    count: usize,
}

impl<'a> UnrecognizedOptions<'a> {
    pub(crate) fn parse(bytes: &'a [u8], count: usize) -> Result<Self, error::WireError> {
        let mut reader = wire::WireReader::new(bytes);
        for _ in 0..count {
            let _opt = reader.read_cstr()?;
        }

        reader.ensure_eof(error::WireMessageKind::NegotiateProtocolVersion)?;

        Ok(Self { bytes, count })
    }

    /// Iterates over unrecognized option names in wire order without allocating.
    #[must_use]
    pub fn iter(&self) -> UnrecognizedOptionsIter<'a> {
        UnrecognizedOptionsIter {
            reader: wire::WireReader::new(self.bytes),
            remaining: self.count,
        }
    }

    /// Returns the number of unrecognized option names.
    #[must_use]
    pub const fn len(&self) -> usize {
        self.count
    }

    /// Returns `true` if no options were unrecognized.
    #[must_use]
    pub const fn is_empty(&self) -> bool {
        self.count == 0
    }
}

impl<'a> IntoIterator for UnrecognizedOptions<'a> {
    type Item = &'a str;
    type IntoIter = UnrecognizedOptionsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

impl<'a> IntoIterator for &UnrecognizedOptions<'a> {
    type Item = &'a str;
    type IntoIter = UnrecognizedOptionsIter<'a>;

    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Iterator over validated option names in [`UnrecognizedOptions`].
#[derive(Debug, Clone)]
pub struct UnrecognizedOptionsIter<'a> {
    reader: wire::WireReader<'a>,
    remaining: usize,
}

impl<'a> Iterator for UnrecognizedOptionsIter<'a> {
    type Item = &'a str;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        self.remaining -= 1;

        self.reader.read_cstr().ok().map(wire::WireStr::as_str)
    }
}
