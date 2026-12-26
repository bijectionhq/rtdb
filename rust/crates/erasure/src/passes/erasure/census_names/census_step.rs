//! Evidence required to release a census name or skip an expiry row.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (counters > 0 || groups > 0),
))]
pub(super) fn names_nothing(counters: usize, groups: usize) -> bool {
    counters == 0 && groups == 0
}

/// Only a version of the current table gets a mask lookup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> masked == Some(false)))]
pub(super) fn is_unheld(masked: Option<bool>) -> bool {
    match masked { Some(covered) => !covered, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> same_table && admitted))]
pub(super) fn counts_place(same_table: bool, admitted: bool) -> bool {
    same_table && admitted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> places == 1))]
pub(super) fn is_one_place(places: usize) -> bool {
    places == 1
}

/// No prefix proves a place for a table that is not placed by key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> unique == Some(true)))]
pub(super) fn tells_place(unique: Option<bool>) -> bool {
    match unique { Some(alone) => alone, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match generation { Some(at) => at, None => 0 },
))]
pub(super) fn generation_of(generation: Option<u64>) -> u64 {
    match generation { Some(start) => start, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        subjects * size <= usize::MAX ==> out == subjects * size,
        subjects * size > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn masks_bytes(subjects: usize, size: usize) -> usize {
    match subjects.checked_mul(size) { Some(total) => total, None => usize::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !known && live > 0))]
pub(super) fn holds_unread(known: bool, live: usize) -> bool {
    !known && live != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> live == 0))]
pub(super) fn holds_without_root(live: usize) -> bool {
    live > 0
}

/// Only explicit negative evidence excludes a table or row from expiry review.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> reached == Some(false)))]
pub(super) fn may_reach(reached: Option<bool>) -> bool {
    match reached { Some(found) => found, None => true }
}

/// The least byte string strictly above the last key still includes every extension of it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == last@.push(0u8)))]
pub(super) fn key_after(last: Vec<u8>) -> Vec<u8> {
    let mut next = last;
    next.push(0);
    next
}
