//! An authenticated sample is an interval. Only its lower endpoint can expire a lease.
//! The upper endpoint can start a lease after an operation that preceded the sample.
use std::{future::Future, pin::Pin};
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window;
pub use window::{DeadlineVerdict, TimeWindow, TrustedTime};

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
    use rtdb_value::timestamp::Timestamp;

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
