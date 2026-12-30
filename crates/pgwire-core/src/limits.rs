//! Validated resource limits enforced while decoding and encoding PostgreSQL wire frames.

use std::num::NonZeroUsize;

use crate::error;

/// Minimum valid value of the 32-bit length prefix in bytes (the length field counts itself).
pub const MIN_FRAME_BYTES: usize = 4;

/// Maximum representable value of the 32-bit wire frame length prefix in bytes.
pub const MAX_FRAME_BYTES_UPPER: usize = u32::MAX as usize;

/// Default maximum wire frame length in bytes (64 MiB).
///
/// Caps allocations before reading length-prefixed PostgreSQL v3 messages, preventing a malformed
/// `u32` length header from exhausting proxy memory.
pub const DEFAULT_MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Default maximum number of pipelined frontend messages buffered before a `Sync`.
///
/// Bounds memory usage per connection under extended-query pipelining.
pub const DEFAULT_MAX_PIPELINE_DEPTH: usize = 1024;

/// Validated maximum length-prefixed frame size in bytes, guaranteed within `4..=u32::MAX`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MaxFrameBytes(u32);

impl MaxFrameBytes {
    /// Default maximum frame size (`64 MiB`).
    pub const DEFAULT: Self = Self(64 * 1024 * 1024);

    /// Validates that `value` lies within `MIN_FRAME_BYTES..=MAX_FRAME_BYTES_UPPER`.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidMaxFrameBytes`] if `value < 4` or `value > u32::MAX`.
    pub const fn new(value: usize) -> Result<Self, error::WireError> {
        if value < MIN_FRAME_BYTES || value > MAX_FRAME_BYTES_UPPER {
            return Err(error::WireError::InvalidMaxFrameBytes { value });
        }

        #[expect(
            clippy::cast_possible_truncation,
            reason = "value is bounded by MAX_FRAME_BYTES_UPPER (u32::MAX) above; try_from is not const fn"
        )]
        Ok(Self(value as u32))
    }

    /// Returns the validated byte cap as a `usize`.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0 as usize
    }

    /// Returns the validated byte cap as a `u32`.
    #[must_use]
    pub const fn get_u32(self) -> u32 {
        self.0
    }

    pub(crate) fn check_len(self, len: usize) -> Result<u32, error::WireError> {
        if len > self.get() {
            return Err(error::WireError::FrameTooLarge {
                length: len,
                limit: self.get(),
            });
        }

        u32::try_from(len).map_err(|_| error::WireError::LengthOverflow)
    }

    pub(crate) fn checked_frame_len(
        self,
        header_len: usize,
        body_len: usize,
    ) -> Result<u32, error::WireError> {
        let len = header_len
            .checked_add(body_len)
            .ok_or(error::WireError::LengthOverflow)?;

        self.check_len(len)
    }
}

impl Default for MaxFrameBytes {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<usize> for MaxFrameBytes {
    type Error = error::WireError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<MaxFrameBytes> for usize {
    fn from(value: MaxFrameBytes) -> Self {
        value.get()
    }
}

/// Validated maximum extended-query pipeline depth (guaranteed `>= 1`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct MaxPipelineDepth(NonZeroUsize);

impl MaxPipelineDepth {
    /// Default maximum pipeline depth (`1024`).
    pub const DEFAULT: Self =
        Self(NonZeroUsize::MIN.saturating_add(DEFAULT_MAX_PIPELINE_DEPTH - 1));

    /// Validates that `value` is non-zero.
    ///
    /// # Errors
    ///
    /// Returns [`error::WireError::InvalidMaxPipelineDepth`] if `value == 0`.
    pub const fn new(value: usize) -> Result<Self, error::WireError> {
        let Some(nz) = NonZeroUsize::new(value) else {
            return Err(error::WireError::InvalidMaxPipelineDepth { value });
        };

        Ok(Self(nz))
    }

    /// Returns the validated depth cap.
    #[must_use]
    pub const fn get(self) -> usize {
        self.0.get()
    }
}

impl Default for MaxPipelineDepth {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<usize> for MaxPipelineDepth {
    type Error = error::WireError;

    fn try_from(value: usize) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<MaxPipelineDepth> for usize {
    fn from(value: MaxPipelineDepth) -> Self {
        value.0.get()
    }
}

/// Resource limits enforced while decoding and encoding PostgreSQL wire frames.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FrameLimits {
    /// Maximum allowed length-prefixed frame size in bytes.
    pub max_frame_bytes: MaxFrameBytes,
    /// Maximum allowed frontend messages buffered before `Sync` (and in-flight `Sync` count).
    pub max_pipeline_depth: MaxPipelineDepth,
}

impl FrameLimits {
    /// Constructs a [`FrameLimits`] with validated frame size and pipeline depth caps.
    #[must_use]
    pub const fn new(max_frame_bytes: MaxFrameBytes, max_pipeline_depth: MaxPipelineDepth) -> Self {
        Self {
            max_frame_bytes,
            max_pipeline_depth,
        }
    }
}

impl Default for FrameLimits {
    fn default() -> Self {
        Self {
            max_frame_bytes: MaxFrameBytes::DEFAULT,
            max_pipeline_depth: MaxPipelineDepth::DEFAULT,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_match_constants() {
        let limits = FrameLimits::default();
        assert_eq!(limits.max_frame_bytes.get(), DEFAULT_MAX_FRAME_BYTES);
        assert_eq!(limits.max_pipeline_depth.get(), DEFAULT_MAX_PIPELINE_DEPTH);
    }

    #[test]
    fn max_frame_bytes_bounds() {
        assert_eq!(
            MaxFrameBytes::new(3),
            Err(error::WireError::InvalidMaxFrameBytes { value: 3 })
        );
        assert_eq!(MaxFrameBytes::new(MIN_FRAME_BYTES).unwrap().get(), 4);
        assert_eq!(
            MaxFrameBytes::new(MAX_FRAME_BYTES_UPPER).unwrap().get(),
            MAX_FRAME_BYTES_UPPER
        );
        assert_eq!(usize::from(MaxFrameBytes::try_from(128).unwrap()), 128);
    }

    #[test]
    fn max_pipeline_depth_bounds() {
        assert_eq!(
            MaxPipelineDepth::new(0),
            Err(error::WireError::InvalidMaxPipelineDepth { value: 0 })
        );
        assert_eq!(MaxPipelineDepth::new(1).unwrap().get(), 1);
        assert_eq!(usize::from(MaxPipelineDepth::try_from(8).unwrap()), 8);
    }
}
