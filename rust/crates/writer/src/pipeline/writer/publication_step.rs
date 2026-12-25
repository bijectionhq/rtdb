//! What the writer may let go and admit for a staged publication, given what is recorded.
//!
//! `verification/verus/publication_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The longest lease of a staged part, in microseconds.
pub const LONGEST_LEASE: i64 = 30_000_000;

/// Whether a staged part's lease is live at the time that the record gets.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Lapse {
    Live,
    /// The lease is over, and no record of the log says so yet. The log gets one before anybody is told.
    Unrecorded,
    /// The lease is over by the time of a record that the log holds.
    Recorded,
}

/// Whether the key of a staged payload may be retired. `epoch` is the writer that claimed it, `through` the last writer that
/// the installed root speaks for, and `named` says that this root names the payload.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (epoch <= through && !named)))]
pub fn lets_payload_go(epoch: u64, through: u64, named: bool) -> bool { epoch <= through && !named }

/// Whether a stage may have a lease until `until`. `live` says that the deadline is later than every time that the keepers may
/// mean, and `earliest` is the earliest of them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (live && until <= earliest + LONGEST_LEASE)))]
pub fn may_lease(live: bool, until: i64, earliest: i64) -> bool { live && within_longest(until, earliest) }

/// Whether a lease until `until` is no longer than the longest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until <= earliest + LONGEST_LEASE)))]
pub fn within_longest(until: i64, earliest: i64) -> bool {
    earliest > i64::MAX - LONGEST_LEASE || until <= earliest + LONGEST_LEASE
}

/// `at` is the time that the record gets, `cutoff` the end of the lease, and `ordered` the latest time that the log holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Live <==> at < cutoff,
        out is Recorded <==> at >= cutoff && ordered >= cutoff,
))]
pub fn lapse(at: i64, cutoff: i64, ordered: i64) -> Lapse {
    if at < cutoff {
        Lapse::Live
    } else if ordered < cutoff {
        Lapse::Unrecorded
    } else {
        Lapse::Recorded
    }
}

/// Whether a staged part is over: it has a lease, and even the earliest time that the keepers may mean, `earliest`, has reached
/// its end. No Publish can take such a part, and a part without a lease stays until somebody publishes or abandons it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (until matches Some(end) && end <= earliest)))]
pub fn is_over(until: Option<i64>, earliest: i64) -> bool {
    match until {
        Some(end) => end <= earliest,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_part_whose_lease_the_keepers_have_passed_is_over() {
        assert!(is_over(Some(20), 20) && is_over(Some(20), 21));
        assert!(!is_over(Some(20), 19) && !is_over(None, i64::MAX));
    }
}
