//! How far one pass of `SegmentLog::drop_covered` may go.
//!
//! A pass drops the oldest segments first and can stop after any of them. A segment ends where the next one begins, so the
//! log then begins right after the last dropped segment. Whether a recovery may begin there is the writer's to choose, by
//! the end that it passes (`flush::drop_scope`).
//!
//! `verification/verus/covered_drop` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The records through `last` may go: the checkpoint covers them, and the writer needs none of them.
// lean-link: covered_drop = RTDB.System.Multi.RetirementA.dropTail
pub open spec fn may_go(last: u64, covered: u64, through: u64) -> bool {
    last <= covered && last <= through
}

/// The last position before `base`. No record is at position 0.
pub open spec fn last_before(base: u64) -> u64 {
    if base == 0 { 0 } else { (base - 1) as u64 }
}

} // verus!

/// The end of a segment whose successor begins at `next_base`, if every record through that end may go.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(end) ==> end == last_before(next_base) && may_go(end, covered, through),
        out is None ==> !may_go(last_before(next_base), covered, through),
))]
pub(super) fn droppable(next_base: u64, covered: u64, through: u64) -> Option<u64> {
    let end = if next_base == 0 { 0 } else { next_base - 1 };
    if end <= covered && end <= through { Some(end) } else { None }
}
