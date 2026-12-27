use crate::{error::{Anomaly, Result}, timestamp::Timestamp};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_op;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_order;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod event_position;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod header;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod interval;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod log_cutoff;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod origin_bytes;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod position_bytes;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod row_rank;

pub use event_op::EventOp;
pub use event_order::NewestEvent;
pub use event_position::EventPosition;
pub use header::{EventHeader, EventOrigin, RowVersion};
use interval::IntervalParts;
pub use interval::{Interval, TemporalBounds};
pub use log_cutoff::TimedLogCutoff;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TimedLogCutoff {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        (out is Ok) == (before.0 > 0 && log_cutoff::names_a_certificate(certificate_sha256@)),
        out matches Ok(cutoff) ==> cutoff.parts() == (before.0, certificate_sha256@),
        out matches Err(refusal) ==> refusal.raised_by(crate::errors::TIMED_LOG_CUTOFF),
    ))]
    pub fn new(before: Timestamp, certificate_sha256: [u8; 32]) -> Result<Self> {
        Self::certified(before, certificate_sha256, uncertified_cutoff)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::TIMED_LOG_CUTOFF)))]
fn uncertified_cutoff() -> Anomaly {
    Anomaly::from_code(crate::errors::TIMED_LOG_CUTOFF, "A timed log cutoff needs a positive time and exact certificate digest")
}

impl Interval {
    pub const ALL: Self = Self { lower: Timestamp::MIN, upper: Timestamp::MAX };
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Interval {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower.0 <= upper.0 ==> (out matches Ok(range) && range.ends() == (lower.0, upper.0)),
        lower.0 > upper.0 ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn new(lower: Timestamp, upper: Timestamp) -> Result<Self> { Self::ordered(lower, upper, reversed_range) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        lower <= upper ==> (out matches Ok(range) && range.ends() == (lower, upper)),
        lower > upper ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)),
    ))]
    pub fn from_micros(lower: i64, upper: i64) -> Result<Self> { Self::new(Timestamp(lower), Timestamp(upper)) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        at.0 < i64::MAX ==> (out matches Ok(range) && range.ends().0 == at.0 && range.ends().1 == at.0 + 1),
        at.0 == i64::MAX ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::TIME_OVERFLOW)),
    ))]
    pub fn at(at: Timestamp) -> Result<Self> {
        match at.next() {
            Ok(end) => Self::new(at, end),
            Err(refusal) => Err(refusal),
        }
    }

    /// The times from `lower` through `inclusive_upper`. The last timestamp is the unbounded end, so it stays the bound.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures ({
        let end = if inclusive_upper.0 < i64::MAX { inclusive_upper.0 + 1 } else { i64::MAX as int };
        &&& lower.0 <= end ==> (out matches Ok(range) && range.ends().0 == lower.0 && range.ends().1 == end)
        &&& lower.0 > end ==> (out matches Err(refusal) && refusal.raised_by(crate::errors::INVALID_TEMPORAL_RANGE))
    })))]
    pub fn between(lower: Timestamp, inclusive_upper: Timestamp) -> Result<Self> {
        Self::new(lower, inclusive_upper.following_or_last())
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.raised_by(crate::errors::INVALID_TEMPORAL_RANGE)))]
fn reversed_range() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_TEMPORAL_RANGE, "Temporal range must have lower <= upper")
}

impl TryFrom<IntervalParts> for Interval {
    type Error = Anomaly;
    fn try_from(parts: IntervalParts) -> Result<Self> { Self::new(parts.lower, parts.upper) }
}
impl From<Interval> for IntervalParts {
    fn from(value: Interval) -> Self { Self { lower: value.lower, upper: value.upper } }
}
impl Default for Interval { fn default() -> Self { Self::ALL } }

#[cfg(test)]
mod timed_log_cutoff_tests {
    use super::*;

    #[test]
    fn timed_log_cutoff_requires_positive_time_and_nonzero_certificate() {
        let before = Timestamp(1);
        let certificate = [7; 32];
        let cutoff = TimedLogCutoff::new(before, certificate).unwrap();
        assert_eq!(cutoff.before(), before);
        assert_eq!(cutoff.certificate_sha256(), certificate);
        assert!(TimedLogCutoff::new(Timestamp(0), certificate).is_err());
        assert!(TimedLogCutoff::new(Timestamp(-1), certificate).is_err());
        assert_eq!(TimedLogCutoff::new(before, [0; 32]).unwrap_err().code.name, "rtdb.owned/timed-log-cutoff");
    }
}

#[cfg(test)]
#[test]
fn merged_rank_preserves_every_id_byte_and_the_page_tie_breakers() {
    for bit in 0..128 {
        let id = 1_u128 << bit;
        let rank = time_step::row_rank(id.to_be_bytes(), -1, (3, 5), 7, 11, 13);
        assert_eq!(rank, (id, -1, (3, 5), 7, 11, 13));
    }
}
