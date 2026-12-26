use crate::{error::{Anomaly, Result}, timestamp::{EpochError, Timestamp}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

impl Timestamp {
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Timestamp {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.0 < i64::MAX ==> (out matches Ok(next) && next.0 == self.0 + 1),
        self.0 == i64::MAX ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::TIME_OVERFLOW)),
    ))]
    pub fn next(self) -> Result<Self> {
        self.following(no_following_chronon)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (0 <= nanos < 1_000_000_000 && i64::MIN <= seconds * 1_000_000 + nanos / 1_000 <= i64::MAX),
        out matches Ok(at) ==> at.0 * 1_000 <= seconds * 1_000_000_000 + nanos < (at.0 + 1) * 1_000,
        out matches Err(refusal) ==> refusal.raised_by(
            if 0 <= nanos < 1_000_000_000 { crate::errors::TIME_OVERFLOW } else { crate::errors::INVALID_INSTANT }),
    ))]
    pub fn from_epoch_parts(seconds: i64, nanos: i32) -> Result<Self> {
        match Self::epoch_micros(seconds, nanos) {
            Ok(at) => Ok(at),
            Err(EpochError::InvalidNanos) => Err(Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second")),
            Err(EpochError::Overflow) => Err(Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds microsecond timestamp range")),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::TIME_OVERFLOW)))]
fn no_following_chronon() -> Anomaly {
    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Timestamp has no following chronon")
}
