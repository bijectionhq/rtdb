use crate::{error::{Anomaly, Result}, timestamp::{EpochError, Timestamp}};

impl Timestamp {
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);

    pub fn next(self) -> Result<Self> {
        self.following(no_following_chronon)
    }

    pub fn from_epoch_parts(seconds: i64, nanos: i32) -> Result<Self> {
        Self::epoch_micros(seconds, nanos).map_err(|why| match why {
            EpochError::InvalidNanos => Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second"),
            EpochError::Overflow => Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds microsecond timestamp range"),
        })
    }
}

fn no_following_chronon() -> Anomaly {
    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Timestamp has no following chronon")
}
