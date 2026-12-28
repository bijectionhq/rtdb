use crate::{error::{Anomaly, Result}, timestamp::Timestamp};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
use interval::IntervalParts;
pub use interval::{Interval, TemporalBounds};

/// How far a clock that RTDB trusts may be behind the time, in microseconds, unless a policy says otherwise: the bound of a
/// keeper's clock (X-7) and of a host's wall clock (X-19), which the same service disciplines.
pub const DEFAULT_MAX_BEHIND_US: u64 = 500_000;

impl Interval {
    pub const ALL: Self = Self { lower: Timestamp::MIN, upper: Timestamp::MAX };
}

impl TryFrom<IntervalParts> for Interval {
    type Error = Anomaly;
    fn try_from(parts: IntervalParts) -> Result<Self> { Self::new(parts.lower, parts.upper) }
}
impl From<Interval> for IntervalParts {
    fn from(value: Interval) -> Self { Self { lower: value.lower, upper: value.upper } }
}
impl Default for Interval { fn default() -> Self { Self::ALL } }
