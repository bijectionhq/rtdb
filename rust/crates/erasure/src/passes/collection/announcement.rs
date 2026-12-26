//! What the announcement of a recovery point decides for a pass that deletes.
//!
//! A sender announces the root object of a point, reads that its root is still the newest, and only then sends. A pass that
//! deletes reads the register first and the announcements after it. So one of the two always sees the other, wherever either
//! of them stops. `RTDB.Reclaim.PointAnnouncement` proves it from these two decisions.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The announcements were read after a register that named the newest root of the decision already, or a later one.
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.answerCovers
pub open spec fn answer_covers(read_for: int, same: bool, newest: int) -> bool {
    newest < read_for || (newest == read_for && same)
}

/// A recovery takes the newest complete point, so an older one claims nothing.
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.claimsBeside
pub open spec fn claims_beside(at: int, complete: Option<int>) -> bool {
    match complete {
        Some(whole) => whole <= at,
        None => true,
    }
}

}

/// Whether the announcements of a member that were read for its newest root at `read_for` still count for a decision whose
/// own reading found the newest root at `newest`. `same` says that both are one root, because two can stand at one position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == answer_covers(read_for as int, same, newest as int),
))]
pub(super) fn answer_holds(read_for: u64, same: bool, newest: u64) -> bool {
    if newest == read_for { return same; }
    newest < read_for
}

/// Only a complete negative reading lets the object go. A damaged or previously unread point might name it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !(named matches Some(found) && !found),
))]
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.pointHolds
pub(super) fn point_holds(named: Option<bool>) -> bool {
    !matches!(named, Some(false))
}

/// Whether the point of a root at `at` can claim an object beside the newest complete point, whose root is at `complete`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == claims_beside(at as int, match complete { Some(whole) => Some(whole as int), None => None }),
))]
pub(super) fn can_claim(at: u64, complete: Option<u64>) -> bool {
    match complete {
        Some(last) => at >= last,
        None => true,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_known_miss_releases_an_object() {
        assert!(point_holds(None));
        assert!(point_holds(Some(true)));
        assert!(!point_holds(Some(false)));
    }

    #[test]
    fn an_answer_counts_for_the_root_it_was_read_for_and_for_none_that_came_later() {
        assert!(answer_holds(7, true, 7) && answer_holds(7, false, 6));
        assert!(!answer_holds(7, false, 7) && !answer_holds(7, false, 8));
    }

    #[test]
    fn a_point_older_than_a_complete_one_claims_nothing() {
        assert!(can_claim(3, None) && can_claim(7, Some(7)) && !can_claim(6, Some(7)));
    }
}
