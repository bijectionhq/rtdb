//! The lease row stores an absolute deadline. An arm uses the upper bound
//! after retirement. Expiry requires a fresh lower bound at or beyond it.
use std::time::Duration;

use rtdb_domain::lapse;
use rtdb_keys::keyrings::{KEY_WATCH, L_KEY};
use rtdb_domain::time::{TimeOracle, TimeWindow};
use rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Ord, PartialOrd, Hash, serde::Serialize, serde::Deserialize)]
#[serde(transparent)]
pub struct Deadline(Timestamp);

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Verdict {
    Past,
    NotYet,
    Undetermined,
}

#[derive(Clone, Copy)]
pub struct Observation {
    lower: Timestamp,
    upper: Timestamp,
}

impl From<TimeWindow> for Observation {
    fn from(sample: TimeWindow) -> Self {
        Self { lower: sample.lower().timestamp(), upper: sample.upper() }
    }
}

impl Observation {
    #[cfg(test)]
    pub(crate) fn exact(at: i64) -> Self { Self { lower: Timestamp(at), upper: Timestamp(at) } }

    pub fn lower(self) -> Timestamp { self.lower }
    pub fn upper(self) -> Timestamp { self.upper }
}

#[async_trait::async_trait]
pub trait RetirementClock: Send + Sync {
    async fn observe(&self) -> Result<Observation>;
}

#[async_trait::async_trait]
impl<T: TimeOracle + ?Sized> RetirementClock for std::sync::Arc<T> {
    async fn observe(&self) -> Result<Observation> {
        self.time_window().await.map(Observation::from)
    }
}

impl Deadline {
    pub const fn from_micros(at: i64) -> Self { Self(Timestamp(at)) }
    pub const fn as_timestamp(self) -> Timestamp { self.0 }
    pub const fn as_micros(self) -> i64 { self.0.0 }

    fn overflow() -> Anomaly {
        Anomaly::from_code(rtdb_log::errors::DEADLINE_OVERFLOW, "The lease exceeds the timestamp range")
    }

    pub fn after_key_lease(now: Observation) -> Result<Self> {
        lapse::deadline_with_rate_margin(now.upper, L_KEY.saturating_add(KEY_WATCH), lapse::HOST_SLOWEST_RATE_PPM)
            .map(Self).ok_or_else(Self::overflow)
    }

    pub fn after(now: Observation, duration: Duration) -> Result<Self> {
        lapse::arm(now.upper, duration).map(Self).ok_or_else(Self::overflow)
    }

    pub fn after_late_writes(self) -> Option<Self> {
        lapse::arm(self.0, rtdb_store::register::REQUEST_IN_FLIGHT).map(Self)
    }

    pub fn judge(self, now: Observation) -> Verdict {
        if self.0 <= now.lower { Verdict::Past }
        else if now.upper < self.0 { Verdict::NotYet }
        else { Verdict::Undetermined }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_lower_endpoint_expires_a_lease() {
        let now = Observation { lower: Timestamp(10), upper: Timestamp(20) };
        assert_eq!(Deadline::from_micros(10).judge(now), Verdict::Past);
        assert_eq!(Deadline::from_micros(11).judge(now), Verdict::Undetermined);
        assert_eq!(Deadline::from_micros(20).judge(now), Verdict::Undetermined);
        assert_eq!(Deadline::from_micros(21).judge(now), Verdict::NotYet);
        assert_eq!(Deadline::after(now, Duration::from_micros(3)).unwrap().as_micros(), 23);
        assert!(Deadline::after_key_lease(Observation::exact(i64::MAX)).is_err());
    }
}
