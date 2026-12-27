//! Evidence required to skip an expiry row.
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
