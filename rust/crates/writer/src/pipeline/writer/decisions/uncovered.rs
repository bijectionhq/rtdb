//! How many commits the loss of a region can cost a database, and whether one more may be acknowledged.
//!
//! A region that is lost is replaced from its newest certified cut. Every acknowledged commit above that cut is gone, so
//! the distance from the cut to the head is what a loss costs at that moment. A cell that states a limit admits a user
//! write only while the version it would take lies within the limit above the covered version.
//!
//! `verification/verus/uncovered` mounts this file; the link area `uncovered` proves `admits` equal to that of Lean
//! `RTDB.Writer.RegionExposure`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: uncovered = RTDB.Writer.RegionExposure.admits
pub open spec fn admits(head: u64, ahead: u64, covered: u64, limit: u64) -> bool {
    head + ahead < covered + limit
}

}

/// `head` is the newest version the writer decided, acknowledged or not, and `ahead` how many writes were admitted since.
/// A cut that certifies nothing of a database covers what its birth inherited.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out ==> head + ahead <= u64::MAX,
        out ==> admits(head, ahead, covered, limit),
        head + ahead <= u64::MAX ==> out == admits(head, ahead, covered, limit),
))]
pub(super) fn admits_uncovered(head: u64, ahead: u64, covered: u64, limit: u64) -> bool {
    match head.checked_add(ahead) {
        Some(newest) => newest < covered || newest - covered < limit,
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_the_accumulated_head_must_fit_the_version_word() {
        let last = u64::MAX;
        assert!(admits_uncovered(last - 1, 1, last, 2));
        assert!(!admits_uncovered(last - 1, 2, last, 2));
        assert!(admits_uncovered(last - 2, 1, last - 2, 2));
        assert!(!admits_uncovered(last - 2, 2, last - 2, 2));
    }
}
