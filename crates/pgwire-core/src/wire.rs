//! Zero-copy wire strings, encoding trait, and internal checked reader/writer helpers.

use std::fmt;

use bytes::{BufMut, Bytes, BytesMut};

use crate::{error, frame, limits};

/// Validated UTF-8, NUL-free borrowed wire string.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WireStr<'a>(&'a str);

impl<'a> WireStr<'a> {
    /// Validates that `s` contains no interior NUL (`0x00`) bytes.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InteriorNullByte`] if `s` contains a NUL byte.
    pub const fn new(s: &'a str) -> Result<Self, error::WireError> {
        let bytes = s.as_bytes();
        let mut i = 0;
        while i < bytes.len() {
            if bytes[i] == 0 {
                return Err(error::WireError::InteriorNullByte);
            }

            i += 1;
        }

        Ok(Self(s))
    }

    /// Returns the underlying validated string slice.
    #[must_use]
    pub const fn as_str(self) -> &'a str {
        self.0
    }
}

impl AsRef<str> for WireStr<'_> {
    fn as_ref(&self) -> &str {
        self.0
    }
}

impl fmt::Display for WireStr<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.0)
    }
}

impl<'a> TryFrom<&'a str> for WireStr<'a> {
    type Error = error::WireError;

    fn try_from(value: &'a str) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

/// Wire encoding trait enforcing [`limits::FrameLimits`] on every emitted frame.
pub trait Encode {
    /// Encodes `self` into `dst`, validating frame size against `limits`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if the encoded frame exceeds `limits`, overflows `u32`, or
    /// violates field constraints.
    fn encode<B: BufMut>(
        &self,
        dst: &mut B,
        limits: limits::FrameLimits,
    ) -> Result<(), error::WireError>;

    /// Encodes `self` into a fresh [`Bytes`] buffer under `limits`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError`] if [`Self::encode`] fails.
    fn encode_to_bytes(&self, limits: limits::FrameLimits) -> Result<Bytes, error::WireError> {
        let mut buf = BytesMut::new();
        self.encode(&mut buf, limits)?;

        Ok(buf.freeze())
    }
}

#[derive(Debug, Clone)]
pub(crate) struct WireReader<'a>(&'a [u8]);

impl<'a> WireReader<'a> {
    pub(crate) const fn new(bytes: &'a [u8]) -> Self {
        Self(bytes)
    }

    pub(crate) const fn remaining(&self) -> &'a [u8] {
        self.0
    }

    pub(crate) fn read_u8(
        &mut self,
        message: error::WireMessageKind,
    ) -> Result<u8, error::WireError> {
        let (&first, rest) = self
            .0
            .split_first()
            .ok_or(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::UnexpectedEnd,
            })?;
        self.0 = rest;

        Ok(first)
    }

    pub(crate) fn read_i16(
        &mut self,
        message: error::WireMessageKind,
    ) -> Result<i16, error::WireError> {
        let bytes = self.read_exact(2, message)?;

        Ok(i16::from_be_bytes([bytes[0], bytes[1]]))
    }

    pub(crate) fn read_non_negative_i16(
        &mut self,
        message: error::WireMessageKind,
    ) -> Result<u16, error::WireError> {
        let raw = self.read_i16(message)?;

        u16::try_from(raw).map_err(|_| error::WireError::InvalidPayload {
            message,
            reason: error::PayloadViolation::NegativeCount,
        })
    }

    pub(crate) fn read_i32(
        &mut self,
        message: error::WireMessageKind,
    ) -> Result<i32, error::WireError> {
        let bytes = self.read_exact(4, message)?;

        Ok(i32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_u32(
        &mut self,
        message: error::WireMessageKind,
    ) -> Result<u32, error::WireError> {
        let bytes = self.read_exact(4, message)?;

        Ok(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
    }

    pub(crate) fn read_exact(
        &mut self,
        len: usize,
        message: error::WireMessageKind,
    ) -> Result<&'a [u8], error::WireError> {
        if self.0.len() < len {
            return Err(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::UnexpectedEnd,
            });
        }

        let (head, tail) = self.0.split_at(len);
        self.0 = tail;

        Ok(head)
    }

    pub(crate) fn read_cstr(&mut self) -> Result<WireStr<'a>, error::WireError> {
        let Some(pos) = self.0.iter().position(|&b| b == 0) else {
            return Err(error::WireError::MissingNullTerminator);
        };

        let s = std::str::from_utf8(&self.0[..pos]).map_err(|_| error::WireError::InvalidUtf8)?;
        self.0 = &self.0[pos + 1..];

        Ok(WireStr(s))
    }

    pub(crate) const fn ensure_eof(
        &self,
        message: error::WireMessageKind,
    ) -> Result<(), error::WireError> {
        if !self.0.is_empty() {
            return Err(error::WireError::InvalidPayload {
                message,
                reason: error::PayloadViolation::TrailingBytes,
            });
        }

        Ok(())
    }
}

pub(crate) struct WireWriter<'a, B> {
    dst: &'a mut B,
    max_frame_bytes: limits::MaxFrameBytes,
}

impl<'a, B: BufMut> WireWriter<'a, B> {
    pub(crate) const fn new(dst: &'a mut B, max_frame_bytes: limits::MaxFrameBytes) -> Self {
        Self {
            dst,
            max_frame_bytes,
        }
    }

    pub(crate) fn write_tagged(
        &mut self,
        tag: u8,
        body_len: usize,
        write_body: impl FnOnce(&mut BodyWriter<'_, B>),
    ) -> Result<(), error::WireError> {
        let len_u32 = self
            .max_frame_bytes
            .checked_frame_len(frame::LENGTH_FIELD_LEN, body_len)?;

        self.dst.put_u8(tag);
        self.dst.put_u32(len_u32);

        let mut body = BodyWriter {
            dst: self.dst,
            written: 0,
        };
        write_body(&mut body);
        debug_assert_eq!(body.written(), body_len);

        Ok(())
    }

    pub(crate) fn write_untagged(
        &mut self,
        code: u32,
        body_len: usize,
        write_body: impl FnOnce(&mut BodyWriter<'_, B>),
    ) -> Result<(), error::WireError> {
        let len_u32 = self
            .max_frame_bytes
            .checked_frame_len(frame::STARTUP_HEADER_LEN, body_len)?;

        self.dst.put_u32(len_u32);
        self.dst.put_u32(code);

        let mut body = BodyWriter {
            dst: self.dst,
            written: 0,
        };
        write_body(&mut body);
        debug_assert_eq!(body.written(), body_len);

        Ok(())
    }
}

pub(crate) struct BodyWriter<'a, B> {
    dst: &'a mut B,
    written: usize,
}

impl<B: BufMut> BodyWriter<'_, B> {
    pub(crate) fn put_u8(&mut self, byte: u8) {
        self.dst.put_u8(byte);
        self.written += 1;
    }

    pub(crate) fn put_i32(&mut self, value: i32) {
        self.dst.put_i32(value);
        self.written += size_of::<i32>();
    }

    pub(crate) fn put_slice(&mut self, slice: &[u8]) {
        self.dst.put_slice(slice);
        self.written += slice.len();
    }

    pub(crate) fn put_cstr(&mut self, s: WireStr<'_>) {
        self.put_slice(s.as_str().as_bytes());
        self.put_u8(0);
    }

    pub(crate) const fn written(&self) -> usize {
        self.written
    }
}
