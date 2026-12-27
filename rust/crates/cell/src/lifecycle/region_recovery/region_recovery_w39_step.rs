//! Which databases one failover may name, and how long its reader may read.
//!
//! `verification/verus/w39_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The end of a window of `length` from `now`, or the last instant where that is past it.
pub(super) open spec fn end_of(now: i64, length: i64) -> int {
    if now + length > i64::MAX { i64::MAX as int } else { now + length }
}

}

/// Whether a failover names some database and at most `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 0 < databases <= most))]
pub(super) fn is_counted(databases: usize, most: usize) -> bool {
    databases > 0 && databases <= most
}

/// Whether `ids` distinct ids give each database a source and a replacement of its own, none of them nil.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> 2 * databases <= ids && !nil))]
pub(super) fn names_each_once(ids: usize, databases: usize, nil: bool) -> bool {
    !nil && databases <= ids / 2
}

/// When a grant of `length` that begins at `now` ends. It ends with time itself where the sum is past it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= length,
    ensures
        now <= out,
        out == end_of(now, length),
))]
pub(super) fn grant_end(now: i64, length: i64) -> i64 {
    if now > i64::MAX - length { i64::MAX } else { now + length }
}
