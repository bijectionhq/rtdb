//! An authenticated sample is an interval. Only its lower endpoint can expire a lease.
//! The upper endpoint can start a lease after an operation that preceded the sample.
use std::{future::Future, pin::Pin};
use rtdb_value::{error::Result, timestamp::Timestamp};
#[cfg(all(verus_keep_ghost, feature = "verus"))]
use vstd::prelude::*;

/// The skew has already been deducted from the reading.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TrustedTime {
    bound_us: i64,
    skew_us: u64,
}

impl TrustedTime {
    pub fn bound_us(self) -> i64 { self.bound_us }
    pub fn skew_us(self) -> u64 { self.skew_us }
    pub fn timestamp(self) -> Timestamp { Timestamp(self.bound_us) }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TimeWindow {
    lower: TrustedTime,
    upper: Timestamp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub enum DeadlineVerdict {
    Past,
    NotYet,
    Undetermined,
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
impl DeadlineVerdict {
    #[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_spec(out => ensures
        out == if lower matches Some(lo) && lo >= deadline { Self::Past }
            else if upper matches Some(hi) && hi < deadline { Self::NotYet }
            else { Self::Undetermined }
    ))]
    pub fn at(lower: Option<i64>, upper: Option<i64>, deadline: i64) -> Self {
        match lower {
            Some(lo) if lo >= deadline => Self::Past,
            _ => match upper {
                Some(hi) if hi < deadline => Self::NotYet,
                _ => Self::Undetermined,
            },
        }
    }
}

impl TimeWindow {
    pub fn judge(self, deadline: Timestamp) -> DeadlineVerdict {
        DeadlineVerdict::at(Some(self.lower.bound_us()), Some(self.upper.0), deadline.0)
    }

    /// Logkeeper already applied the clock allowances to this bound.
    pub fn from_bound(bound_us: u64, skew_us: u64) -> Option<Self> {
        let bound_us = i64::try_from(bound_us).ok()?;
        let upper = Timestamp(bound_us.checked_add_unsigned(skew_us)?);
        if upper.0 == i64::MAX { return None; }
        Some(Self { lower: TrustedTime { bound_us, skew_us }, upper })
    }

    pub fn from_readings(lo: i64, hi: i64, ahead_us: u64, behind_us: u64) -> Option<Self> {
        if lo > hi { return None; }
        let bound_us = lo.checked_sub_unsigned(ahead_us)?;
        let upper = Timestamp(hi.checked_add_unsigned(behind_us)?);
        if bound_us == i64::MIN || upper.0 == i64::MAX { return None; }
        Some(Self { lower: TrustedTime { bound_us, skew_us: ahead_us }, upper })
    }

    pub fn lower(self) -> TrustedTime { self.lower }
    pub fn upper(self) -> Timestamp { self.upper }
}

/// Each request needs an observation begun after the call. Failure conveys no time.
pub trait TimeOracle: Send + Sync {
    fn time_window(&self) -> Pin<Box<dyn Future<Output = Result<TimeWindow>> + Send + '_>>;

    fn trusted_time(&self) -> Pin<Box<dyn Future<Output = Result<TrustedTime>> + Send + '_>> {
        Box::pin(async move { Ok(self.time_window().await?.lower()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asymmetric_margins_apply_once_and_never_wrap() {
        let sample = TimeWindow::from_readings(20, 25, 7, 3).unwrap();
        assert_eq!(sample.lower().bound_us(), 13);
        assert_eq!(sample.lower().skew_us(), 7);
        assert_eq!(sample.upper(), Timestamp(28));
        assert!(TimeWindow::from_readings(25, 20, 7, 3).is_none());
        assert!(TimeWindow::from_readings(i64::MIN + 1, 0, 1, 0).is_none());
        assert!(TimeWindow::from_readings(0, i64::MAX - 1, 0, 1).is_none());
        assert!(TimeWindow::from_readings(i64::MIN, 0, 1, 0).is_none());
        assert!(TimeWindow::from_readings(0, i64::MAX, 0, 1).is_none());
    }
}
