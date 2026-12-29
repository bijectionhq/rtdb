#![allow(unexpected_cfgs)]

//! When a write may prepare the round that gives its commit time beside its reads.
//!
//! No keeper judges the time of an append, so every decided write takes its time from a witness round. A write that names no
//! lower bound and no earlier receipt may ask for its round before it is ordered; any other write is ordered on a round that
//! began after it. Verus area `retained_watch_ack` checks both decisions, and link area `cut_action` proves them equal to Lean
//! `RTDB.Writer.AppendWitness.{mayProbe, receiptAbsent}`.

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: cut_action = RTDB.Writer.AppendWitness.mayProbe
pub(super) open spec fn may_probe_spec(
    ordinary: bool, publication: bool, raw_start: bool, raw_end: bool, effective_start: bool,
) -> bool {
    ordinary && !publication && !raw_start && !raw_end && !effective_start
}

// lean-link: cut_action = RTDB.Writer.AppendWitness.receiptAbsent
pub(super) open spec fn receipt_absent_spec<T, E>(lookup: Result<Option<T>, E>) -> bool {
    match lookup {
        Err(_) => false,
        Ok(Some(_)) => false,
        Ok(None) => true,
    }
}

} // verus!

/// Whether the round of a write may begin before the write is ordered. The grant judges an effective upper bound.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == may_probe_spec(ordinary, publication, raw_start, raw_end, effective_start),
))]
pub(super) fn may_probe(
    ordinary: bool, publication: bool, raw_start: bool, raw_end: bool, effective_start: bool,
) -> bool {
    ordinary && !(publication || raw_start || raw_end || effective_start)
}

/// A durable read still owed cannot stand in for the absence of a retry.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == receipt_absent_spec(lookup)))]
pub(super) fn receipt_absent<T, E>(lookup: Result<Option<T>, E>) -> bool {
    match lookup {
        Ok(None) => true,
        Ok(Some(_)) | Err(_) => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_open_time_needs_an_ordinary_order_and_a_complete_receipt_miss() {
        assert!(may_probe(true, false, false, false, false));
        assert!(!may_probe(false, false, false, false, false));
        assert!(!may_probe(true, true, false, false, false));
        assert!(!may_probe(true, false, true, false, false));
        assert!(!may_probe(true, false, false, true, false));
        assert!(!may_probe(true, false, false, false, true));
        assert!(receipt_absent::<u64, u8>(Ok(None)));
        assert!(!receipt_absent::<u64, u8>(Ok(Some(0))));
        assert!(!receipt_absent::<u64, u8>(Err(0)));
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (!has_horizon && open_window),
))]
pub(super) fn open_for_preparation(has_horizon: bool, open_window: bool) -> bool {
    open_window && !has_horizon
}
