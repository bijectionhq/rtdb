use std::{num::NonZeroU64, time::Duration};

use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};

/// Strictly positive outbound timeout (Pass F §3.4, I10-37).
/// Eliminates "zero disables" vs "zero means 60 s" ambiguity structurally.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "u64", into = "u64")]
pub struct NonZeroTimeout(Duration);

impl NonZeroTimeout {
    pub fn new(duration: Duration) -> Result<Self> {
        if !crate::outbound_step::timeout_duration_valid(duration.as_secs(), duration.subsec_nanos()) {
            return Err(Anomaly::from_code(crate::errors::OUTBOUND_TIMEOUT, "Outbound timeout must be non-zero"));
        }
        Ok(Self(duration))
    }

    /// A timeout that the type already shows to be positive, for a constant.
    pub const fn of_secs(secs: NonZeroU64) -> Self { Self(Duration::from_secs(secs.get())) }

    pub fn from_millis(millis: u64) -> Result<Self> {
        Self::new(Duration::from_millis(millis))
    }

    pub fn from_secs(secs: u64) -> Result<Self> {
        Self::new(Duration::from_secs(secs))
    }

    pub const fn as_duration(self) -> Duration {
        self.0
    }
}

impl TryFrom<u64> for NonZeroTimeout {
    type Error = Anomaly;

    fn try_from(millis: u64) -> Result<Self> {
        Self::from_millis(millis)
    }
}

impl From<NonZeroTimeout> for u64 {
    fn from(value: NonZeroTimeout) -> Self {
        u64::try_from(value.0.as_millis()).unwrap_or(u64::MAX)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn non_zero_timeout_refuses_zero() {
        assert_eq!(NonZeroTimeout::new(Duration::ZERO).unwrap_err().code.name, "rtdb/outbound-timeout");
        assert_eq!(NonZeroTimeout::from_millis(0).unwrap_err().code.name, "rtdb/outbound-timeout");
        assert_eq!(NonZeroTimeout::from_secs(5).unwrap().as_duration(), Duration::from_secs(5));
        assert_eq!(NonZeroTimeout::of_secs(NonZeroU64::new(5).unwrap()), NonZeroTimeout::from_secs(5).unwrap());
    }
}
