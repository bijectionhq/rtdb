use crate::{error::{Anomaly, Result}, timestamp::{EpochError, Timestamp}};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "epoch_timestamp_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod epoch_timestamp_step;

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
        match epoch_timestamp_step::from_parts(seconds, nanos) {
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

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn epoch_floor_preserves_both_limits_and_refusal_priority() {
    for at in [Timestamp::MIN, Timestamp(-1), Timestamp(0), Timestamp::MAX] {
        let (seconds, nanos) = at.epoch_parts();
        assert_eq!(Timestamp::from_epoch_parts(seconds, nanos + 999).unwrap(), at);
    }
    assert_eq!(Timestamp::from_epoch_parts(i64::MAX, -1).unwrap_err().code, crate::errors::INVALID_INSTANT);
    assert_eq!(Timestamp::from_epoch_parts(i64::MIN, 1_000_000_000).unwrap_err().code, crate::errors::INVALID_INSTANT);
    assert_eq!(Timestamp::from_epoch_parts(i64::MAX, 0).unwrap_err().code, crate::errors::TIME_OVERFLOW);
}
