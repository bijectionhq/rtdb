//! Which member a family transaction touches, whose time it carries, and when its progress counts.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn progressed(before: bool, moved: bool, keys_retained: bool) -> bool {
    before || moved || !keys_retained
}

pub open spec fn carried<T>(fresh: bool, lower: Option<T>) -> Option<T> {
    if fresh { None } else { lower }
}
}

/// The member that a directory slot holds is the one that was asked for.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == asked,
))]
pub(super) fn names_member(held: u128, asked: u128) -> bool {
    held == asked
}

/// A purge collects only the named history, and only under the ledger that owes the purge.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> held == asked && same_ledger,
))]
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

/// A family owes work while a member awaits its resolution or an erased key is still held.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> !pending_members && key_targets == 0,
))]
pub(super) fn owes_progress(pending_members: bool, key_targets: usize) -> bool {
    pending_members || key_targets > 0
}

/// A settlement that resolved no member is no progress.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> resolved != 0,
))]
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
