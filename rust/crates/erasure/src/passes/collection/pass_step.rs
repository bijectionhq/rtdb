//! What a pass owes, what a walk has met, and when a disposal runs again.
//!
//! `verification/verus/w18_c03_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// When a disposal runs again that keeps an object `condemned` until a time. It never waits past its `next` pass.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= next,
        condemned matches Some(at) ==> out <= at && (out == at || out == next),
        condemned is None ==> out == next,
))]
pub(super) fn runs_again(condemned: Option<i64>, next: i64) -> i64 {
    match condemned {
        Some(at) => if at < next { at } else { next },
        None => next,
    }
}

/// What an audit notes of `count` entries. It names no database that has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> count == 0,
        out matches Some(noted) ==> noted == count,
))]
pub(super) fn audited(count: usize) -> Option<usize> {
    if count == 0 { None } else { Some(count) }
}

/// Whether a writer still appends to the segment that keeps `pack`. A log that is not hot has no such segment.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> appended == Some(pack)))]
pub(super) fn is_appended(appended: Option<u128>, pack: u128) -> bool {
    match appended {
        Some(segment) => segment == pack,
        None => false,
    }
}

/// Whether a pass has nothing to settle: no record, and no published root that took over from a claim.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> records > 0 || published > 0))]
pub(super) fn settles_nothing(records: usize, published: usize) -> bool {
    records == 0 && published == 0
}

/// Whether a pass deleted something, so that it may stop and still get on.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> deleted == 0))]
pub(super) fn has_begun(deleted: usize) -> bool {
    deleted > 0
}

/// Whether a log has a floor that an archived opening can vouch for. Position zero lies before the first commit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> position == 0))]
pub(super) fn is_floored(position: u64) -> bool {
    position != 0
}

/// Whether a name with a second part lies under an allocation: its first part names the published objects, and a third
/// `follows`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !published || !follows))]
pub(super) fn is_allocated(published: bool, follows: bool) -> bool {
    published && follows
}

/// Whether a walk has `found` its object, once it met one that is the object or is not. It never forgets it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures found ==> out, met ==> out, out ==> found || met))]
pub(super) fn finds(found: bool, met: bool) -> bool {
    found || met
}

/// Which names a walk of a root follows.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: erase_review
pub(super) enum Names {
    /// All that the root keeps reachable now, with what erases put in place of its objects. A page that is gone refuses.
    Current,
    /// Those of a birth catalog. It outlives its own pages, which go once no root names them, so a page that is gone or lost
    /// its key is a gap.
    Birth,
    /// Only what the root's own pages name, which is the same for as long as they are stored. What an erase put in place of
    /// an object later is not among them. A page that is gone, lost its key or is damaged is a gap.
    Own,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: erase_review = RTDB.Erase.Review.pageGap
pub(super) open spec fn page_gap_spec(walk: Names, damaged: bool, went: bool) -> bool {
    match walk {
        Names::Current => false,
        Names::Birth => went,
        Names::Own => went || damaged,
    }
}

}

/// A gap remains unread evidence. A current walk must instead return the failure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == page_gap_spec(follow, damaged, went)))]
pub(super) fn page_gap(follow: Names, damaged: bool, went: bool) -> bool {
    match follow {
        Names::Current => false,
        Names::Birth => went,
        Names::Own => leaves_gap(damaged, went),
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn current_roots_never_skip_pages_and_only_own_walks_pass_damage() {
    for damaged in [false, true] {
        for went in [false, true] {
            assert!(!page_gap(Names::Current, damaged, went));
            assert_eq!(page_gap(Names::Birth, damaged, went), went);
            assert_eq!(page_gap(Names::Own, damaged, went), went || damaged);
        }
    }
}

/// Whether a page that did not open leaves a gap in what a walk names. Every other error refuses the walk.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !damaged && !went))]
pub(super) fn leaves_gap(damaged: bool, went: bool) -> bool {
    damaged || went
}

/// Whether nothing that a pass retired is still `pending`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending == 0))]
pub(super) fn is_settled(pending: usize) -> bool {
    pending == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (stored && through != registered)))]
pub(super) fn reject_image(stored: bool, through: u64, registered: u64) -> bool {
    stored && through != registered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!(loaded || root))))]
pub(super) fn needs_withdrawn_roots(loaded: bool, root: bool) -> bool {
    !loaded && !root
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (probed && claimed)))]
pub(super) fn claim_blocks_sweep(probed: bool, claimed: bool) -> bool {
    probed && claimed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (root_remains ==> root)))]
pub(super) fn may_delete_before_roots(root: bool, root_remains: bool) -> bool {
    root || !root_remains
}

#[cfg(test)]
#[test]
fn a_new_claim_stops_a_probe_and_a_remaining_root_blocks_non_roots() {
    assert!(claim_blocks_sweep(true, true));
    assert!(!claim_blocks_sweep(false, true));
    assert!(!claim_blocks_sweep(true, false));
    assert!(may_delete_before_roots(true, true));
    assert!(!may_delete_before_roots(false, true));
    assert!(may_delete_before_roots(false, false));
}
