//! Which keys a file holds beside another, how much of a MANIFEST is left to read, and the length that a record states.
//!
//! `verification/verus/w35_c05_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What stands from `offset` to `end`, if anything does.
pub open spec fn rest(offset: u64, end: u64) -> Option<u64> {
    if offset < end { Some((end - offset) as u64) } else { None }
}

}

/// Whether a key is in a file, by how the smallest key of the file compares with it and how it compares with the largest one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> from_smallest == Ordering::Greater || to_largest == Ordering::Greater,
))]
pub(super) fn holds_key(from_smallest: Ordering, to_largest: Ordering) -> bool {
    !matches!(from_smallest, Ordering::Greater) && !matches!(to_largest, Ordering::Greater)
}

/// Whether a file ends before the next one begins, by how its largest key compares with the smallest key of that one. A key that both
/// name is shared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> to_next == Ordering::Less))]
pub(super) fn ends_before(to_next: Ordering) -> bool {
    matches!(to_next, Ordering::Less)
}

/// How many bytes a replay has still to read. `None` once it read them all.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == rest(offset, end),
        out matches Some(left) ==> left > 0 && offset + left == end,
))]
pub(super) fn unread(offset: u64, end: u64) -> Option<u64> {
    if offset < end { Some(end - offset) } else { None }
}

/// The length that a record states for its payload. `None` where the payload is empty, or longer than a reader takes or the field
/// can state.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> 1 <= length <= most && length <= u32::MAX,
        out matches Some(stated) ==> stated == length,
))]
pub(super) fn stated_length(length: usize, most: usize) -> Option<u32> {
    if 0 < length && length <= most && length <= u32::MAX as usize { Some(length as u32) } else { None }
}
