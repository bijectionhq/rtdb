//! How a family publication follows the one before it.
//!
//! `verification/verus/w29_c17_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The newest erase that still waits. None is older than every one.
pub open spec fn newer(prior: Option<u64>, next: Option<u64>) -> bool {
    next is Some && (prior is None || prior->0 < next->0)
}

}

/// Whether a publication is of the epoch of the one before it, or of a later one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> before <= epoch,
))]
pub(super) fn intake_advances(before: u64, epoch: u64) -> bool {
    epoch >= before
}

/// Once every prior retirement is accounted for, growth means that at least one key was retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> !preserved,
    (out == Some(true)) <==> (preserved && previous < current),
    (out == Some(false)) <==> (preserved && current <= previous),
))]
pub(super) fn retirement_change(preserved: bool, previous: usize, current: usize) -> Option<bool> {
    if preserved { Some(current > previous) } else { None }
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Eq, PartialEq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Admission { Retired, StaleBirth, Keep, Replace }

/// A new member with an outstanding erase needs a replacement image even at its first publication.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is Retired) <==> retired,
    (out is StaleBirth) <==> (!retired && !live && birth <= epoch),
    (out is Keep) <==> (!retired && (live || (epoch < birth && !outstanding))),
    (out is Replace) <==> (!retired && !live && epoch < birth && outstanding),
))]
pub(super) fn admission(retired: bool, live: bool, birth: u64, epoch: u64, outstanding: bool) -> Admission {
    if retired { Admission::Retired }
    else if live { Admission::Keep }
    else if !birth_is_new(birth, epoch) { Admission::StaleBirth }
    else if outstanding { Admission::Replace }
    else { Admission::Keep }
}

/// Whether a member waits for a newer erase than before, which discards the old contents.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> newer(prior, next),
))]
pub(super) fn erase_is_newer(prior: Option<u64>, next: Option<u64>) -> bool {
    match (prior, next) {
        (_, None) => false,
        (None, Some(_)) => true,
        (Some(held), Some(found)) => held < found,
    }
}

/// A member keeps its root and its entire birth record, including the source cut and feed key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (same_root && same_birth)))]
pub(super) fn same_lineage(same_root: bool, same_birth: bool) -> bool {
    same_root && same_birth
}

/// A discard still requires replacement when the outstanding erase did not advance.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (discarded || newer(prior, next))))]
pub(super) fn replaces_payload(discarded: bool, prior: Option<u64>, next: Option<u64>) -> bool {
    discarded || erase_is_newer(prior, next)
}

/// Whether a member that the last publication did not hold was born after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> epoch < birth,
))]
pub(super) fn birth_is_new(birth: u64, epoch: u64) -> bool {
    birth > epoch
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn publication_preserves_retirements_and_distinguishes_new_debt() {
    assert_eq!(retirement_change(false, 1, 2), None);
    assert_eq!(retirement_change(true, 1, 1), Some(false));
    assert_eq!(retirement_change(true, 1, 2), Some(true));
    assert_eq!(admission(true, true, 4, 3, true), Admission::Retired);
    assert_eq!(admission(false, true, 3, 3, true), Admission::Keep);
    assert_eq!(admission(false, false, 3, 3, true), Admission::StaleBirth);
    assert_eq!(admission(false, false, 4, 3, true), Admission::Replace);
    assert_eq!(admission(false, false, 4, 3, false), Admission::Keep);
    assert!(!same_lineage(true, false));
    assert!(!same_lineage(false, true));
    assert!(replaces_payload(true, Some(7), Some(7)));
    assert!(replaces_payload(false, Some(7), Some(8)));
    assert!(!replaces_payload(false, Some(7), Some(7)));
}
