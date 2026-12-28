//! What one reading of the time says of a deadline.
//!
//! `verification/verus/log_retirement_row` mounts this file and `rust/crates/reclaim-ledger` verifies it in place.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
