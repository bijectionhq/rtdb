//! Which member a family transaction touches, whose time it carries, and when its progress counts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: family_member = RTDB.Read.FamilyIntake.collectionChanged
pub open spec fn progressed(before: bool, moved: bool, keys_retained: bool) -> bool {
    before || !keys_retained || moved
}

pub open spec fn carried<T>(fresh: bool, lower: Option<T>) -> Option<T> {
    if fresh { None } else { lower }
}

// lean-link: family_member = RTDB.Read.FamilyIntake.earlyWitness
pub open spec fn early_witness(fresh: bool, present: bool) -> bool {
    !fresh && present
}
}

/// The member that a directory slot holds is the one that was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == asked),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.namesMember
pub(crate) fn names_member(held: u128, asked: u128) -> bool {
    held == asked
}

/// A purge collects only the named history, and only under the ledger that owes the purge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (held == asked && same_ledger),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.purgeHistory
pub(super) fn is_purge_history(held: u128, asked: u128, same_ledger: bool) -> bool {
    names_member(held, asked) && same_ledger
}

/// A fresh attempt folds its time inside the journal turn of its decision, so only the other routes carry it here.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == carried(fresh, lower),
))]
pub(super) fn carried_time<T>(fresh: bool, lower: Option<T>) -> Option<T> {
    if fresh { None } else { lower }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Preparation<T> { RequireTurn, Witness(T), Ready }

/// Fresh work needs capacity before lending the member. A retry may only fold its witness here.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    (out is RequireTurn) == fresh,
    (out is Witness) == early_witness(fresh, lower is Some),
    out matches Preparation::Witness(time) ==> lower == Some(time),
    (out is Ready) == (!fresh && lower is None),
))]
pub(super) fn prepare<T>(fresh: bool, lower: Option<T>) -> Preparation<T> {
    match carried_time(fresh, lower) {
        Some(time) => Preparation::Witness(time),
        None if fresh => Preparation::RequireTurn,
        None => Preparation::Ready,
    }
}

/// A family owes work while a member awaits its resolution or an erased key is still held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (pending_members || key_targets > 0),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.progressNeeded
pub(super) fn owes_progress(pending_members: bool, key_targets: usize) -> bool {
    pending_members || key_targets > 0
}

/// A settlement that resolved no member is no progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (resolved != 0),
))]
// lean-link: family_member = RTDB.Read.FamilyIntake.settlementChanged
pub(super) fn settled_any(resolved: usize) -> bool {
    resolved > 0
}

/// A collection is progress if it moved the floor or let the erased keys go. Progress is never taken back.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == progressed(before, moved, keys_retained),
))]
pub(super) fn advanced(before: bool, moved: bool, keys_retained: bool) -> bool {
    before || moved || !keys_retained
}

#[cfg(all(test, not(verus_keep_ghost)))]
#[test]
fn a_retry_never_needs_a_turn_and_releasing_keys_counts_at_a_stationary_floor() {
    assert!(matches!(prepare(true, Some(7)), Preparation::RequireTurn));
    assert!(matches!(prepare(true, None::<i64>), Preparation::RequireTurn));
    assert!(matches!(prepare(false, Some(7)), Preparation::Witness(7)));
    assert!(matches!(prepare(false, None::<i64>), Preparation::Ready));
    assert!(!is_purge_history(1, 2, true));
    assert!(!is_purge_history(1, 1, false));
    assert!(is_purge_history(u128::MAX, u128::MAX, true));
    assert!(owes_progress(false, 1));
    assert!(!advanced(settled_any(0), false, true));
    assert!(advanced(settled_any(1), false, true));
    assert!(advanced(settled_any(0), false, false));
}
