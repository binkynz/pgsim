//! Sans-IO deterministic virtual clock types for SQL time virtualization.
//!
//! All timestamps and deltas use pure integer arithmetic with zero OS clock reads (`SystemTime`,
//! `Instant`) and zero external dependencies. Civil-date formatting uses Howard Hinnant's
//! Euclidean `civil_from_days` algorithm over UTC epoch microseconds.

use std::{fmt, time::Duration};

use serde::{Deserialize, Serialize};

use crate::error;

/// Minimum representable [`SimTimestamp`] (`1970-01-01T00:00:00.000000Z`).
pub const MIN_SIM_TIMESTAMP_MICROS: i64 = 0;

/// Maximum representable [`SimTimestamp`] (`9999-12-31T23:59:59.999999Z`).
pub const MAX_SIM_TIMESTAMP_MICROS: i64 = 253_402_300_799_999_999;

/// Default initial virtual clock epoch (`2023-11-14T22:13:20.000000Z`).
pub const DEFAULT_INITIAL_EPOCH_MICROS: i64 = 1_700_000_000_000_000;

/// Microseconds per millisecond.
const MICROS_PER_MILLI: u64 = 1_000;

/// Microseconds per second.
const MICROS_PER_SEC: u64 = 1_000_000;

/// Signed microseconds per second.
const MICROS_PER_SEC_I64: i64 = 1_000_000;

/// Seconds per UTC day (ignoring leap seconds, matching POSIX/RFC 3339/PostgreSQL).
const SECS_PER_DAY: i64 = 86_400;

/// Seconds per hour.
const SECS_PER_HOUR: i64 = 3_600;

/// Seconds per minute.
const SECS_PER_MINUTE: i64 = 60;

/// Day offset from Unix epoch (`1970-01-01`) to proleptic Gregorian epoch `0000-03-01`.
const DAYS_FROM_UNIX_TO_CIVIL_EPOCH: i64 = 719_468;

/// Number of days in one 400-year Gregorian era (`365 * 400 + 97`).
const DAYS_PER_ERA: i64 = 146_097;

/// Validated UTC timestamp represented as microseconds since the Unix epoch.
///
/// Always satisfies `MIN_SIM_TIMESTAMP_MICROS <= self.0 <= MAX_SIM_TIMESTAMP_MICROS`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "i64", into = "i64")]
pub struct SimTimestamp(i64);

impl SimTimestamp {
    /// Default initial virtual timestamp (`2023-11-14T22:13:20.000000Z`).
    pub const DEFAULT: Self = Self(DEFAULT_INITIAL_EPOCH_MICROS);

    /// Unix epoch timestamp (`1970-01-01T00:00:00.000000Z`).
    pub const UNIX_EPOCH: Self = Self(MIN_SIM_TIMESTAMP_MICROS);

    /// Maximum supported UTC timestamp (`9999-12-31T23:59:59.999999Z`).
    pub const MAX: Self = Self(MAX_SIM_TIMESTAMP_MICROS);

    /// Validates and constructs a [`SimTimestamp`] from Unix epoch microseconds.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidTimestamp`] if `micros` falls outside
    /// `MIN_SIM_TIMESTAMP_MICROS..=MAX_SIM_TIMESTAMP_MICROS`.
    pub const fn from_epoch_micros(micros: i64) -> Result<Self, error::CoreError> {
        if micros < MIN_SIM_TIMESTAMP_MICROS || micros > MAX_SIM_TIMESTAMP_MICROS {
            return Err(error::CoreError::InvalidTimestamp { micros });
        }

        Ok(Self(micros))
    }

    /// Validates and constructs a [`SimTimestamp`] from Unix epoch seconds.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::InvalidTimestamp`] if `secs * 1_000_000` overflows `i64` or
    /// falls outside `MIN_SIM_TIMESTAMP_MICROS..=MAX_SIM_TIMESTAMP_MICROS`.
    pub const fn from_epoch_secs(secs: i64) -> Result<Self, error::CoreError> {
        match secs.checked_mul(MICROS_PER_SEC_I64) {
            Some(micros) => Self::from_epoch_micros(micros),
            None => Err(error::CoreError::InvalidTimestamp {
                micros: secs.saturating_mul(MICROS_PER_SEC_I64),
            }),
        }
    }

    /// Returns the UTC timestamp in microseconds since the Unix epoch.
    #[must_use]
    pub const fn epoch_micros(self) -> i64 {
        self.0
    }

    /// Advances this timestamp by `delta` without wrapping or exceeding [`Self::MAX`].
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ClockOverflow`] if `self + delta` overflows or exceeds
    /// [`MAX_SIM_TIMESTAMP_MICROS`].
    pub const fn checked_add(self, delta: ClockDelta) -> Result<Self, error::CoreError> {
        let sum = (self.0 as i128).checked_add(delta.as_micros() as i128);

        let Some(sum) = sum else {
            return Err(error::CoreError::ClockOverflow);
        };

        if sum < MIN_SIM_TIMESTAMP_MICROS as i128 || sum > MAX_SIM_TIMESTAMP_MICROS as i128 {
            return Err(error::CoreError::ClockOverflow);
        }

        // Proof: MIN_SIM_TIMESTAMP_MICROS >= 0 and MAX_SIM_TIMESTAMP_MICROS <= i64::MAX.
        Ok(Self(sum as i64))
    }

    /// Formats this timestamp as RFC 3339 UTC (`YYYY-MM-DDTHH:MM:SS.ffffffZ`).
    #[must_use]
    pub fn to_rfc3339(self) -> String {
        let (year, month, day, hour, minute, second, micros) = self.to_utc_parts();

        format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{micros:06}Z")
    }

    /// Formats this timestamp as a PostgreSQL UTC `TIMESTAMPTZ` literal
    /// (`YYYY-MM-DD HH:MM:SS.ffffff+00`).
    #[must_use]
    pub fn to_pg_timestamptz_literal(self) -> String {
        let (year, month, day, hour, minute, second, micros) = self.to_utc_parts();

        format!("{year:04}-{month:02}-{day:02} {hour:02}:{minute:02}:{second:02}.{micros:06}+00")
    }

    /// Decomposes this timestamp into `(year, month, day, hour, minute, second, microsecond)`.
    #[must_use]
    const fn to_utc_parts(self) -> (i64, u32, u32, u32, u32, u32, u32) {
        let total_secs = self.0.div_euclid(MICROS_PER_SEC_I64);
        let micros = self.0.rem_euclid(MICROS_PER_SEC_I64) as u32;
        let days = total_secs.div_euclid(SECS_PER_DAY);
        let secs_of_day = total_secs.rem_euclid(SECS_PER_DAY);
        let hour = (secs_of_day / SECS_PER_HOUR) as u32;
        let minute = ((secs_of_day % SECS_PER_HOUR) / SECS_PER_MINUTE) as u32;
        let second = (secs_of_day % SECS_PER_MINUTE) as u32;
        let (year, month, day) = civil_from_days(days);

        (year, month, day, hour, minute, second, micros)
    }
}

/// Converts days since `1970-01-01` into proleptic Gregorian `(year, month, day)` using
/// Howard Hinnant's `civil_from_days` algorithm.
const fn civil_from_days(days: i64) -> (i64, u32, u32) {
    let z = days + DAYS_FROM_UNIX_TO_CIVIL_EPOCH;
    let era = z.div_euclid(DAYS_PER_ERA);
    let doe = z.rem_euclid(DAYS_PER_ERA) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = (doy - (153 * mp + 2) / 5 + 1) as u32;
    let month = if mp < 10 { mp + 3 } else { mp - 9 } as u32;
    let year = if month <= 2 { y + 1 } else { y };

    (year, month, day)
}

impl Default for SimTimestamp {
    fn default() -> Self {
        Self::DEFAULT
    }
}

impl TryFrom<i64> for SimTimestamp {
    type Error = error::CoreError;

    fn try_from(micros: i64) -> Result<Self, Self::Error> {
        Self::from_epoch_micros(micros)
    }
}

impl From<SimTimestamp> for i64 {
    fn from(ts: SimTimestamp) -> Self {
        ts.0
    }
}

impl fmt::Display for SimTimestamp {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.to_rfc3339())
    }
}

#[cfg(feature = "schema")]
impl schemars::JsonSchema for SimTimestamp {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("SimTimestamp")
    }

    fn json_schema(_generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "integer",
            "format": "int64",
            "minimum": MIN_SIM_TIMESTAMP_MICROS,
            "maximum": MAX_SIM_TIMESTAMP_MICROS
        })
    }
}

/// Non-negative virtual clock advance increment measured in microseconds.
#[derive(
    Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize,
)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
pub struct ClockDelta(pub u64);

impl ClockDelta {
    /// Zero-microsecond advance delta.
    pub const ZERO: Self = Self(0);

    /// Constructs a [`ClockDelta`] from raw microseconds.
    #[must_use]
    pub const fn from_micros(micros: u64) -> Self {
        Self(micros)
    }

    /// Constructs a [`ClockDelta`] from milliseconds without overflowing `u64` microseconds.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ClockDeltaOverflow`] if `millis * 1_000` overflows `u64`.
    pub const fn from_millis(millis: u64) -> Result<Self, error::CoreError> {
        match millis.checked_mul(MICROS_PER_MILLI) {
            Some(micros) => Ok(Self(micros)),
            None => Err(error::CoreError::ClockDeltaOverflow),
        }
    }

    /// Constructs a [`ClockDelta`] from seconds without overflowing `u64` microseconds.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ClockDeltaOverflow`] if `secs * 1_000_000` overflows `u64`.
    pub const fn from_secs(secs: u64) -> Result<Self, error::CoreError> {
        match secs.checked_mul(MICROS_PER_SEC) {
            Some(micros) => Ok(Self(micros)),
            None => Err(error::CoreError::ClockDeltaOverflow),
        }
    }

    /// Returns the raw delta duration in microseconds.
    #[must_use]
    pub const fn as_micros(self) -> u64 {
        self.0
    }
}

impl TryFrom<Duration> for ClockDelta {
    type Error = error::CoreError;

    fn try_from(duration: Duration) -> Result<Self, Self::Error> {
        let micros = u64::try_from(duration.as_micros())
            .map_err(|_| error::CoreError::ClockDeltaOverflow)?;

        Ok(Self(micros))
    }
}

impl fmt::Display for ClockDelta {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}us", self.0)
    }
}

/// Configuration for a deterministic virtual SQL clock.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[cfg_attr(feature = "schema", derive(schemars::JsonSchema))]
#[serde(deny_unknown_fields)]
#[non_exhaustive]
pub struct VirtualClockConfig {
    /// Starting UTC timestamp exposed before the first advance.
    #[serde(default)]
    pub initial: SimTimestamp,
    /// Optional automatic increment applied after every completed scheduling step.
    #[serde(default)]
    pub step_advance: ClockDelta,
}

impl VirtualClockConfig {
    /// Creates a [`VirtualClockConfig`] starting at `initial` with automatic `step_advance`.
    #[must_use]
    pub const fn new(initial: SimTimestamp, step_advance: ClockDelta) -> Self {
        Self {
            initial,
            step_advance,
        }
    }
}

impl Default for VirtualClockConfig {
    fn default() -> Self {
        Self::new(SimTimestamp::DEFAULT, ClockDelta::ZERO)
    }
}

/// Controls whether PostgreSQL time functions use the real wall clock or a deterministic virtual
/// clock managed by the proxy.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub enum ClockPolicy {
    /// Leave PostgreSQL `NOW()` and `clock_timestamp()` backed by the real system clock.
    #[default]
    WallClock,
    /// Virtualize `NOW()` and `clock_timestamp()` through the `pgsim_clock` schema.
    Virtual(VirtualClockConfig),
}

/// Internal state of [`SimClock`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClockState {
    WallClock,
    Virtual {
        initial: SimTimestamp,
        current: SimTimestamp,
        step_advance: ClockDelta,
    },
}

/// Stateful sans-IO virtual clock owned by the simulation broker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SimClock {
    state: ClockState,
}

impl SimClock {
    /// Constructs a [`SimClock`] governed by `policy`.
    #[must_use]
    pub const fn new(policy: ClockPolicy) -> Self {
        let state = match policy {
            ClockPolicy::WallClock => ClockState::WallClock,
            ClockPolicy::Virtual(cfg) => ClockState::Virtual {
                initial: cfg.initial,
                current: cfg.initial,
                step_advance: cfg.step_advance,
            },
        };

        Self { state }
    }

    /// Returns the original [`ClockPolicy`] (preserving the initial timestamp for trace recording).
    #[must_use]
    pub const fn policy(&self) -> ClockPolicy {
        match self.state {
            ClockState::WallClock => ClockPolicy::WallClock,
            ClockState::Virtual {
                initial,
                step_advance,
                ..
            } => ClockPolicy::Virtual(VirtualClockConfig::new(initial, step_advance)),
        }
    }

    /// Returns the initial [`VirtualClockConfig`] when virtualization is enabled.
    #[must_use]
    pub const fn config(&self) -> Option<VirtualClockConfig> {
        match self.state {
            ClockState::WallClock => None,
            ClockState::Virtual {
                initial,
                step_advance,
                ..
            } => Some(VirtualClockConfig::new(initial, step_advance)),
        }
    }

    /// Returns the current virtual timestamp, or `None` when running on wall clock time.
    #[must_use]
    pub const fn now(&self) -> Option<SimTimestamp> {
        match self.state {
            ClockState::WallClock => None,
            ClockState::Virtual { current, .. } => Some(current),
        }
    }

    /// Advances virtual time by `delta` and returns the updated timestamp.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ClockNotVirtual`] when running in [`ClockPolicy::WallClock`]
    /// mode, or [`error::CoreError::ClockOverflow`] if advancing exceeds
    /// [`MAX_SIM_TIMESTAMP_MICROS`].
    pub fn advance(&mut self, delta: ClockDelta) -> Result<SimTimestamp, error::CoreError> {
        match &mut self.state {
            ClockState::WallClock => Err(error::CoreError::ClockNotVirtual),
            ClockState::Virtual { current, .. } => {
                let next = current.checked_add(delta)?;
                *current = next;

                Ok(next)
            }
        }
    }

    /// Applies the configured per-step advance after a scheduling step completes.
    ///
    /// Returns `Ok(None)` when running on wall clock time or when `step_advance == ClockDelta::ZERO`.
    ///
    /// # Errors
    ///
    /// Returns [`error::CoreError::ClockOverflow`] if the step advance exceeds
    /// [`MAX_SIM_TIMESTAMP_MICROS`].
    pub fn on_step_completed(
        &mut self,
    ) -> Result<Option<(ClockDelta, SimTimestamp)>, error::CoreError> {
        let delta = match self.state {
            ClockState::WallClock => return Ok(None),
            ClockState::Virtual { step_advance, .. } if step_advance == ClockDelta::ZERO => {
                return Ok(None);
            }
            ClockState::Virtual { step_advance, .. } => step_advance,
        };

        let next = self.advance(delta)?;

        Ok(Some((delta, next)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_known_utc_dates_via_integer_math() {
        assert_eq!(
            SimTimestamp::UNIX_EPOCH.to_rfc3339(),
            "1970-01-01T00:00:00.000000Z"
        );
        assert_eq!(
            SimTimestamp::UNIX_EPOCH.to_pg_timestamptz_literal(),
            "1970-01-01 00:00:00.000000+00"
        );
        assert_eq!(
            SimTimestamp::DEFAULT.to_rfc3339(),
            "2023-11-14T22:13:20.000000Z"
        );
        assert_eq!(
            SimTimestamp::MAX.to_rfc3339(),
            "9999-12-31T23:59:59.999999Z"
        );

        // Leap day 2000-02-29 (951782400s).
        let y2k_leap = SimTimestamp::from_epoch_secs(951_782_400).unwrap();
        assert_eq!(y2k_leap.to_rfc3339(), "2000-02-29T00:00:00.000000Z");

        // Leap day 2024-02-29T12:34:56.789012Z.
        let y2024_leap =
            SimTimestamp::from_epoch_micros(1_709_210_096 * 1_000_000 + 789_012).unwrap();
        assert_eq!(y2024_leap.to_rfc3339(), "2024-02-29T12:34:56.789012Z");
        assert_eq!(
            y2024_leap.to_pg_timestamptz_literal(),
            "2024-02-29 12:34:56.789012+00"
        );

        // Non-leap century 2100-03-01 follows 2100-02-28 directly (4107542400s).
        let y2100_feb28 = SimTimestamp::from_epoch_secs(4_107_456_000).unwrap();
        let y2100_mar01 = SimTimestamp::from_epoch_secs(4_107_542_400).unwrap();
        assert_eq!(y2100_feb28.to_rfc3339(), "2100-02-28T00:00:00.000000Z");
        assert_eq!(y2100_mar01.to_rfc3339(), "2100-03-01T00:00:00.000000Z");
    }

    #[test]
    fn validates_timestamp_and_delta_bounds() {
        assert_eq!(
            SimTimestamp::from_epoch_micros(-1),
            Err(error::CoreError::InvalidTimestamp { micros: -1 })
        );
        assert_eq!(
            SimTimestamp::from_epoch_micros(MAX_SIM_TIMESTAMP_MICROS + 1),
            Err(error::CoreError::InvalidTimestamp {
                micros: MAX_SIM_TIMESTAMP_MICROS + 1
            })
        );
        assert!(matches!(
            SimTimestamp::from_epoch_secs(i64::MAX),
            Err(error::CoreError::InvalidTimestamp { .. })
        ));
        assert_eq!(
            SimTimestamp::MAX.checked_add(ClockDelta::from_micros(1)),
            Err(error::CoreError::ClockOverflow)
        );
        assert_eq!(
            SimTimestamp::DEFAULT.checked_add(ClockDelta::from_micros(u64::MAX)),
            Err(error::CoreError::ClockOverflow)
        );
        assert_eq!(
            ClockDelta::from_millis(u64::MAX),
            Err(error::CoreError::ClockDeltaOverflow)
        );
        assert_eq!(
            ClockDelta::from_secs(u64::MAX),
            Err(error::CoreError::ClockDeltaOverflow)
        );
        assert_eq!(
            ClockDelta::try_from(Duration::MAX),
            Err(error::CoreError::ClockDeltaOverflow)
        );
        assert_eq!(
            ClockDelta::try_from(Duration::from_millis(25)).unwrap(),
            ClockDelta::from_micros(25_000)
        );
    }

    #[test]
    fn sim_clock_tracks_wall_and_virtual_transitions() {
        let mut wall = SimClock::new(ClockPolicy::WallClock);
        assert_eq!(wall.policy(), ClockPolicy::WallClock);
        assert_eq!(wall.config(), None);
        assert_eq!(wall.now(), None);
        assert_eq!(
            wall.advance(ClockDelta::from_micros(10)),
            Err(error::CoreError::ClockNotVirtual)
        );
        assert_eq!(wall.on_step_completed(), Ok(None));

        let cfg = VirtualClockConfig::new(
            SimTimestamp::from_epoch_secs(1_000).unwrap(),
            ClockDelta::from_millis(500).unwrap(),
        );
        let mut virt = SimClock::new(ClockPolicy::Virtual(cfg));
        assert_eq!(virt.config(), Some(cfg));
        assert_eq!(virt.now(), Some(cfg.initial));

        let next = virt.advance(ClockDelta::from_secs(2).unwrap()).unwrap();
        assert_eq!(next, SimTimestamp::from_epoch_secs(1_002).unwrap());
        assert_eq!(virt.now(), Some(next));
        // config() retains the initial timestamp for trace serialization.
        assert_eq!(virt.config(), Some(cfg));

        let step = virt.on_step_completed().unwrap().unwrap();
        assert_eq!(step.0, cfg.step_advance);
        assert_eq!(step.1.epoch_micros(), 1_002_500_000);
    }

    #[test]
    fn serde_round_trip_and_rejection() {
        let cfg =
            VirtualClockConfig::new(SimTimestamp::DEFAULT, ClockDelta::from_millis(123).unwrap());
        let json = serde_json::to_string(&cfg).unwrap();
        let decoded: VirtualClockConfig = serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, cfg);

        assert!(serde_json::from_str::<SimTimestamp>("-1").is_err());
        assert!(serde_json::from_str::<SimTimestamp>("253402300800000000").is_err());
    }
}
