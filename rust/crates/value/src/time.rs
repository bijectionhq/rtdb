use crate::{error::{Anomaly, Result}, timestamp::Timestamp};

#[path = "time_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod time_step;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod admission;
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
