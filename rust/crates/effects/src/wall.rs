use std::{
    num::NonZeroU32,
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use rtdb_value::instant_text::Instant as QueryInstant;

/// Civil wall time in signed microseconds since the Unix epoch.
/// Used only for wall-defined protocols, export/log timestamps, and the wall reading of an observed statement instant.
/// Never converts into witnessed time, system time, or monotonic ticks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct WallTime(i64);

impl WallTime {
    pub const UNIX_EPOCH: Self = Self(0);
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);

    pub const fn from_micros(micros: i64) -> Self {
        Self(micros)
    }

    pub const fn as_micros(self) -> i64 {
        self.0
    }

    pub const fn from_millis(millis: i64) -> Option<Self> {
        match millis.checked_mul(1_000) {
            Some(micros) => Some(Self(micros)),
            None => None,
        }
    }

    pub const fn as_millis(self) -> i64 {
        self.0.div_euclid(1_000)
    }

    pub const fn from_secs(secs: i64) -> Option<Self> {
        match secs.checked_mul(1_000_000) {
            Some(micros) => Some(Self(micros)),
            None => None,
        }
    }

    pub const fn as_secs(self) -> i64 {
        self.0.div_euclid(1_000_000)
    }

    pub fn from_system_time(time: SystemTime) -> Self {
        match time.duration_since(UNIX_EPOCH) {
            Ok(delta) => {
                let micros = i64::try_from(delta.as_micros()).unwrap_or(i64::MAX);
                Self(micros)
            }
            Err(error) => {
                let delta = error.duration();
                let whole_micros = delta.as_micros();
                let rounded = if delta.subsec_nanos() % 1_000 == 0 {
                    whole_micros
                } else {
                    whole_micros.saturating_add(1)
                };
                let signed = -i128::try_from(rounded).unwrap_or(i128::MAX);
                let clamped = signed.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
                Self(clamped)
            }
        }
    }

    pub fn to_system_time(self) -> Option<SystemTime> {
        if self.0 >= 0 {
            UNIX_EPOCH.checked_add(Duration::from_micros(self.0 as u64))
        } else {
            let mag = self.0.unsigned_abs();
            UNIX_EPOCH.checked_sub(Duration::from_micros(mag))
        }
    }

    pub fn to_query_instant(self) -> QueryInstant {
        let seconds = self.0.div_euclid(1_000_000);
        let nanos = (self.0.rem_euclid(1_000_000) as u32) * 1_000;
        QueryInstant::new(seconds, nanos).expect("microsecond remainder is below one second")
    }

    pub fn checked_add(self, duration: Duration) -> Option<Self> {
        let delta = i64::try_from(duration.as_micros()).ok()?;
        self.0.checked_add(delta).map(Self)
    }

    pub fn saturating_add(self, duration: Duration) -> Self {
        let total = i128::from(self.0) + i128::try_from(duration.as_micros()).unwrap_or(i128::MAX);
        Self(total.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64)
    }

    pub fn checked_sub(self, duration: Duration) -> Option<Self> {
        let delta = i64::try_from(duration.as_micros()).ok()?;
        self.0.checked_sub(delta).map(Self)
    }

    pub fn duration_since(self, earlier: Self) -> Option<Duration> {
        if self.0 < earlier.0 {
            return None;
        }
        let delta = (i128::from(self.0) - i128::from(earlier.0)) as u64;
        Some(Duration::from_micros(delta))
    }

    pub fn saturating_duration_since(self, earlier: Self) -> Duration {
        self.duration_since(earlier).unwrap_or(Duration::ZERO)
    }
}

/// Passive read-only port supplying host civil time.
pub trait WallClock: Send + Sync {
    fn now(&self) -> WallTime;
}

impl<W: WallClock + ?Sized> WallClock for &W {
    fn now(&self) -> WallTime {
        (**self).now()
    }
}

impl<W: WallClock + ?Sized> WallClock for Arc<W> {
    fn now(&self) -> WallTime {
        (**self).now()
    }
}

/// Constant wall-clock error for one keeper start: an initial offset and a rate in parts per million.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Skew {
    pub offset_micros: i64,
    pub rate_ppm: NonZeroU32,
}

impl Skew {
    pub const NOMINAL_RATE_PPM: NonZeroU32 = match NonZeroU32::new(1_000_000) {
        Some(rate) => rate,
        None => unreachable!(),
    };

    pub const NONE: Self = Self {
        offset_micros: 0,
        rate_ppm: Self::NOMINAL_RATE_PPM,
    };
}

impl Default for Skew {
    fn default() -> Self {
        Self::NONE
    }
}

/// A constant-skew [`WallClock`] view over any inner `WallClock`, anchored at one reading taken at construction.
/// Reading `w` from the inner clock maps to `a + offset_micros + floor((w - a) * rate_ppm / 1_000_000)` in `i128`
/// microseconds, clamped to `WallTime`'s range, so [`Skew::NONE`] is the exact identity.
#[derive(Clone, Debug)]
pub struct Skewed<W: WallClock> {
    inner: W,
    anchor: WallTime,
    skew: Skew,
}

impl<W: WallClock> Skewed<W> {
    pub fn new(inner: W, skew: Skew) -> Self {
        let anchor = inner.now();
        Self {
            inner,
            anchor,
            skew,
        }
    }

    pub fn anchor(&self) -> WallTime {
        self.anchor
    }

    pub fn skew(&self) -> Skew {
        self.skew
    }
}

impl<W: WallClock> WallClock for Skewed<W> {
    fn now(&self) -> WallTime {
        let w = i128::from(self.inner.now().as_micros());
        let a = i128::from(self.anchor.as_micros());
        let scaled = (w - a) * i128::from(self.skew.rate_ppm.get());
        let elapsed = scaled.div_euclid(1_000_000);
        let total = a + i128::from(self.skew.offset_micros) + elapsed;
        let clamped = total.clamp(i128::from(i64::MIN), i128::from(i64::MAX)) as i64;
        WallTime::from_micros(clamped)
    }
}
