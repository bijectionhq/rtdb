//! When an erase goes although a damaged object keeps the newest recovery point incomplete.
//!
//! An incomplete point keeps what the last complete one names, so that an operator can repair the damaged object. The
//! superseded objects can be the last readable copy of the rows in it, and a legal hold can cover those rows. RTDB does not
//! know the holds. So nothing goes before their custodian decided, and the erase waits past its deadline if it has to.
//!
//! With that decision, and inside the margin of the deadline, the pass takes what falls under the erase. The complete point
//! that needs one of those objects is withdrawn first: its root object is the claim that the recovery history holds every
//! object of the point, and that claim may never outlive one of them.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a pass over an incomplete point does next.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
// lean-link: point_announcement
pub(super) enum Step {
    /// Nothing goes, and the last complete point stays.
    Hold,
    /// The claims of the points that need one of the objects go. No object does.
    Withdraw,
    /// The objects go.
    Collect,
}

/// No stored decision releases a live database's recovery point yet.
/// A declared loss settles holds for an ended log only. A live database can acquire another hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out))]
pub(super) fn released_by_custody(_db: u128) -> bool { false }

/// A reachable object stays, and root objects follow their own retirement protocol.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !(reached || root)))]
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.superseded
pub(super) fn superseded(reached: bool, root: bool) -> bool {
    !reached && !root
}

/// Whether the objects that a retirement at `at` names left before `oldest`, the oldest root the database keeps of its own,
/// or with it. Every kept root shows the erase by then, so only an older root names them.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (at <= oldest)))]
pub(super) fn falls_under(at: u64, oldest: u64) -> bool { at <= oldest }

/// Only superseded roots outside the live set can lose their claims.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> newest || kept))]
pub(super) fn withdrawable(newest: bool, kept: bool) -> bool {
    !newest && !kept
}

/// An incomplete listing cannot establish disjointness.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> whole && !overlap))]
pub(super) fn may_need(whole: bool, overlap: bool) -> bool {
    !whole || overlap
}

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.withdrawal
pub(super) open spec fn step_spec(late: bool, waits: bool, released: bool, claimed: bool) -> Step {
    if !(late && waits && released) { Step::Hold }
    else if claimed { Step::Withdraw }
    else { Step::Collect }
}
}

/// The next step where the incident of an erase is due or not (`late`), objects wait to go under it or not (`waits`), the
/// custodian of the legal holds let them go or did not (`released`), and the recovery history may still claim a complete
/// point that needs one of them or not (`claimed`).
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == step_spec(late, waits, released, claimed),
))]
pub(super) fn step(late: bool, waits: bool, released: bool, claimed: bool) -> Step {
    if !late || !waits || !released { return Step::Hold; }
    if claimed { Step::Withdraw } else { Step::Collect }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (history && !exclusive)))]
// lean-link: point_announcement = RTDB.Reclaim.PointAnnouncement.NeedsPoints
pub(super) fn needs_points(history: bool, exclusive: bool) -> bool {
    !exclusive && history
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_complete_disjoint_listing_releases_a_superseded_claim() {
        assert!(!withdrawable(true, false));
        assert!(!withdrawable(false, true));
        assert!(withdrawable(false, false));
        assert!(may_need(false, false));
        assert!(may_need(true, true));
        assert!(!may_need(true, false));
    }

    #[test]
    fn an_object_goes_only_near_the_deadline_and_after_the_claim_that_needs_it() {
        assert_eq!(step(false, true, true, false), Step::Hold);
        assert_eq!(step(true, false, true, true), Step::Hold);
        assert_eq!((step(true, true, true, true), step(true, true, true, false)), (Step::Withdraw, Step::Collect));
    }

    #[test]
    fn nothing_goes_before_the_custodian_of_the_holds_decided() {
        assert_eq!((step(true, true, false, true), step(true, true, false, false)), (Step::Hold, Step::Hold));
        for db in [0, u128::MAX] {
            for claimed in [false, true] {
                assert_eq!(step(true, superseded(false, false), released_by_custody(db), claimed), Step::Hold);
            }
        }
        assert!(superseded(false, false));
        assert!(!superseded(true, false));
        assert!(!superseded(false, true));
    }

    #[test]
    fn a_retirement_past_the_oldest_kept_root_waits_for_the_repair() {
        assert!(falls_under(7, 7) && !falls_under(8, 7));
    }
}
