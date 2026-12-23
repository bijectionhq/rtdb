use crate::{error::{Anomaly, Result}, timestamp::Timestamp};

impl Timestamp {
    pub const MIN: Self = Self(i64::MIN);
    pub const MAX: Self = Self(i64::MAX);

    pub fn next(self) -> Result<Self> {
        self.following(no_following_chronon)
    }

    pub fn from_epoch_parts(seconds: i64, nanos: i32) -> Result<Self> {
        if !(0..1_000_000_000).contains(&nanos) {
            return Err(Anomaly::from_code(crate::errors::INVALID_INSTANT, "Nanoseconds must be within one second"));
        }
        let micros = (seconds as i128) * 1_000_000 + (nanos as i128) / 1_000;
        i64::try_from(micros).map(Self)
            .map_err(|_| Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Instant exceeds microsecond timestamp range"))
    }

    pub fn epoch_parts(self) -> (i64, i32) {
        (self.0.div_euclid(1_000_000), (self.0.rem_euclid(1_000_000) * 1_000) as i32)
    }
}

fn no_following_chronon() -> Anomaly {
    Anomaly::from_code(crate::errors::TIME_OVERFLOW, "Timestamp has no following chronon")
}
