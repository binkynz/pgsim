//! PostgreSQL `COPY` response format and header view types.

use crate::{error, wire};

/// `Copy*Response` format code for text format.
pub const COPY_FORMAT_TEXT: u8 = 0;

/// `Copy*Response` format code for binary format.
pub const COPY_FORMAT_BINARY: u8 = 1;

/// Wire format indicator used by `CopyInResponse`, `CopyOutResponse`, and `CopyBothResponse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum CopyFormat {
    /// Format code `0`: text COPY format.
    Text,
    /// Format code `1`: binary COPY format.
    Binary,
}

impl CopyFormat {
    /// Parses a single-byte COPY format code (`0` or `1`).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidCopyFormat`] for any other value.
    pub const fn from_byte(byte: u8) -> Result<Self, error::WireError> {
        match byte {
            COPY_FORMAT_TEXT => Ok(Self::Text),
            COPY_FORMAT_BINARY => Ok(Self::Binary),
            other => Err(error::WireError::InvalidCopyFormat(other as i16)),
        }
    }

    /// Parses a 16-bit column format code (`0` or `1`).
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidCopyFormat`] for any other value.
    pub const fn from_i16(code: i16) -> Result<Self, error::WireError> {
        if code == COPY_FORMAT_TEXT as i16 {
            Ok(Self::Text)
        } else if code == COPY_FORMAT_BINARY as i16 {
            Ok(Self::Binary)
        } else {
            Err(error::WireError::InvalidCopyFormat(code))
        }
    }

    /// Returns the wire code byte (`0` or `1`).
    #[must_use]
    pub const fn to_byte(self) -> u8 {
        match self {
            Self::Text => COPY_FORMAT_TEXT,
            Self::Binary => COPY_FORMAT_BINARY,
        }
    }
}

impl TryFrom<u8> for CopyFormat {
    type Error = error::WireError;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        Self::from_byte(value)
    }
}

impl TryFrom<i16> for CopyFormat {
    type Error = error::WireError;

    fn try_from(value: i16) -> Result<Self, Self::Error> {
        Self::from_i16(value)
    }
}

impl From<CopyFormat> for u8 {
    fn from(value: CopyFormat) -> Self {
        value.to_byte()
    }
}

impl From<CopyFormat> for i16 {
    fn from(value: CopyFormat) -> Self {
        i16::from(value.to_byte())
    }
}

/// Validated zero-copy payload shared by `CopyInResponse`, `CopyOutResponse`, and
/// `CopyBothResponse`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CopyResponse<'a> {
    format: CopyFormat,
    raw_column_formats: &'a [u8],
}

impl<'a> CopyResponse<'a> {
    /// Constructs a validated [`CopyResponse`] from an overall format and raw big-endian `i16`
    /// column format codes.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidPayload`] if `raw_column_formats.len()` is odd or
    /// exceeds `u16::MAX` columns, or [`error::WireError::InvalidCopyFormat`] if any column
    /// format code is neither `0` nor `1`.
    pub fn new(format: CopyFormat, raw_column_formats: &'a [u8]) -> Result<Self, error::WireError> {
        Self::validate_and_build(
            format,
            raw_column_formats,
            error::WireMessageKind::CopyResponse,
        )
    }

    /// Returns the overall COPY format (text or binary).
    #[must_use]
    pub const fn format(&self) -> CopyFormat {
        self.format
    }

    /// Returns the number of column format codes.
    #[must_use]
    pub const fn column_count(&self) -> u16 {
        (self.raw_column_formats.len() / size_of::<i16>()) as u16
    }

    /// Returns the validated raw big-endian `i16` column format codes (`column_count * 2` bytes).
    #[must_use]
    pub const fn raw_column_formats(&self) -> &'a [u8] {
        self.raw_column_formats
    }

    pub(crate) fn decode(
        reader: &mut wire::WireReader<'a>,
        message: error::WireMessageKind,
    ) -> Result<Self, error::WireError> {
        let format_byte = reader.read_u8(message)?;
        let format = CopyFormat::from_byte(format_byte)?;
        let column_count = reader.read_non_negative_i16(message)?;
        let expected_bytes = usize::from(column_count)
            .checked_mul(size_of::<i16>())
            .ok_or(error::WireError::LengthOverflow)?;
        let raw_column_formats = reader.remaining();

        if raw_column_formats.len() != expected_bytes {
            return Err(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::ColumnFormatLengthMismatch,
            });
        }

        Self::validate_and_build(format, raw_column_formats, message)
    }

    fn validate_and_build(
        format: CopyFormat,
        raw_column_formats: &'a [u8],
        message: error::WireMessageKind,
    ) -> Result<Self, error::WireError> {
        if !raw_column_formats.len().is_multiple_of(size_of::<i16>()) {
            return Err(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::ColumnFormatLengthMismatch,
            });
        }

        if raw_column_formats.len() / size_of::<i16>() > usize::from(u16::MAX) {
            return Err(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::ColumnCountOverflow,
            });
        }

        for chunk in raw_column_formats.as_chunks::<{ size_of::<i16>() }>().0 {
            let code = i16::from_be_bytes(*chunk);
            CopyFormat::from_i16(code)?;
        }

        Ok(Self {
            format,
            raw_column_formats,
        })
    }
}
