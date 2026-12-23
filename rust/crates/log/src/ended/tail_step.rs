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
