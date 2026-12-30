//! What one reading of the time says of a deadline.
//!
//! `verification/verus/log_retirement_row` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Verdict {
    Past,
    NotYet,
    Undetermined,
}

/// Only the lower bound of the reading ends a lease. A reading that straddles the deadline decides nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Past <==> at <= lower,
    out is NotYet <==> lower < at && upper < at,
))]
pub(crate) fn judged(at: i64, lower: i64, upper: i64) -> Verdict {
    if at <= lower {
        Verdict::Past
    } else if upper < at {
        Verdict::NotYet
    } else {
        Verdict::Undetermined
    }
}

/// Neither a missing clock observation nor an unrepresentable deadline witnesses expiry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> verdict == Some(Verdict::Past)))]
pub(crate) fn witnessed_past_step(verdict: Option<Verdict>) -> bool {
    match verdict {
        Some(Verdict::Past) => true,
        Some(Verdict::NotYet) | Some(Verdict::Undetermined) | None => false,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::{judged, witnessed_past_step};

    #[test]
    fn expiry_requires_a_reading_whose_lower_bound_reaches_the_deadline() {
        assert!(!witnessed_past_step(None));
        assert!(!witnessed_past_step(Some(judged(10, 8, 9))));
        assert!(!witnessed_past_step(Some(judged(10, 9, 10))));
        assert!(witnessed_past_step(Some(judged(10, 10, 11))));
    }
}
