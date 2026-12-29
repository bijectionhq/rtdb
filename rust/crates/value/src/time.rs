use crate::error::{Anomaly, Result};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
use interval::IntervalParts;
pub use interval::{Interval, TemporalBounds};

/// How far a clock that RTDB trusts may be behind the time, in microseconds, unless a policy says otherwise: the bound of a
/// keeper's clock (X-7) and of a host's wall clock (X-19), which the same service disciplines.
pub const DEFAULT_MAX_BEHIND_US: u64 = 500_000;

impl TryFrom<IntervalParts> for Interval {
    type Error = Anomaly;
    fn try_from(parts: IntervalParts) -> Result<Self> { Self::new(parts.lower, parts.upper) }
}
impl From<Interval> for IntervalParts {
    fn from(value: Interval) -> Self { Self { lower: value.lower, upper: value.upper } }
}

#[cfg(test)]
#[test]
fn default_bounds_admit_both_ends_of_history_without_clipping() {
    let bounds = TemporalBounds::default();
    assert_eq!(bounds.valid_time, Interval::ALL);
    assert_eq!(bounds.system_time, Interval::ALL);
    let first = Interval::from_micros(i64::MIN, i64::MIN + 1).unwrap();
    let last = Interval::from_micros(i64::MAX - 1, i64::MAX).unwrap();
    for (valid_time, system_time) in [(first, last), (last, first)] {
        let fragment = TemporalBounds { valid_time, system_time };
        assert_eq!(bounds.admit_fragment(fragment, true), Some(fragment));
    }
}
