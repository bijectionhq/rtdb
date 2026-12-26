//! The walk that opens every batch of a dropped log's last segment before the drop is certified.
//!
//! `verification/verus/held_tail` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a verified batch over `(previous_last, last]` is the next one of a walk that has opened everything through
/// `through` and goes to `end`. `linked` says that it is of this segment and continues the walk's chain, and `reseals` that
/// it holds the batch the drop selected as its last one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> previous_last == through && linked && through < last <= end && (last == end ==> reseals),
))]
pub(super) fn extends(through: u64, end: u64, previous_last: u64, last: u64, linked: bool, reseals: bool) -> bool {
    previous_last == through && linked && through < last && last <= end && (last < end || reseals)
}

/// Reject a different database, end witness or pool before reading the head.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_db && dropped && end == last && same_pool),
))]
pub(super) fn basis(same_db: bool, dropped: bool, end: u64, last: u64, same_pool: bool) -> bool {
    same_db && dropped && same_pool && end == last
}

/// The first unopened position exists exactly while the terminal cut is ahead.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (through < end),
        out matches Some(at) ==> at == through + 1 && at <= end,
))]
pub(super) fn next_position(through: u64, end: u64) -> Option<u64> {
    if through < end { Some(through + 1) } else { None }
}

/// Stopping without another position does not by itself certify the tail.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (through == end && selected_chain),
))]
pub(super) fn complete(through: u64, end: u64, selected_chain: bool) -> bool {
    selected_chain && through == end
}
