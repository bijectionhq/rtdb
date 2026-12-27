//! What a collection counts as live, what it gives back and which records it moves.
//!
//! `verification/verus/w30_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// The live bytes of a segment that was read through `end`, with the record that begins at `offset`.
pub open spec fn live_through(live: u64, offset: u64, end: u64) -> int {
    live + end - offset
}
}

/// Whether a segment still has the length that the manifest states.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> stored == stated,
))]
pub(super) fn has_stated_length(stored: u64, stated: u64) -> bool {
    stored == stated
}

/// Whether a segment has another record at `offset`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> offset < len,
))]
pub(super) fn reads_on(offset: u64, len: u64) -> bool {
    offset < len
}

/// The live bytes of a segment with one more live record, which stands from `offset` to `end`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires live <= offset, offset <= end,
    ensures out == live_through(live, offset, end), out <= end,
))]
pub(super) fn with_live(live: u64, offset: u64, end: u64) -> u64 {
    live + (end - offset)
}

/// The bytes of a segment that no reader can reach any more.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires live <= len,
    ensures out + live == len,
))]
pub(super) fn stale_bytes(len: u64, live: u64) -> u64 {
    len - live
}

/// A count of bytes with `more`. `None` where the sum passes the largest count.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> total + more > u64::MAX,
        out matches Some(sum) ==> sum == total + more,
))]
pub(super) fn tallied(total: u64, more: u64) -> Option<u64> {
    if more <= u64::MAX - total { Some(total + more) } else { None }
}

/// How many of the `found` survivors stay listed once a segment was read. The records of a segment that is kept do not move.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        retires ==> out == found,
        !retires ==> out == before,
))]
pub(super) fn listed_survivors(before: usize, found: usize, retires: bool) -> usize {
    if retires { found } else { before }
}

/// Whether a list of segments or of moved records asks for any work.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> listed != 0,
))]
pub(super) fn has_work(listed: usize) -> bool {
    listed > 0
}
