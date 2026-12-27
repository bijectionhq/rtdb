//! Whether the replay of a segment moves on, and whether it was whole.
//!
//! `verification/verus/w41_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The replay came to the decision that the extent of the segment tells of.
pub(super) open spec fn whole(sequence: u64, expected: u64) -> bool { sequence == expected }

/// A page held a record at the place that it was asked for.
pub(super) open spec fn moved(from: u64, at: u64) -> bool { from != at }

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> whole(sequence, expected)))]
pub(super) fn is_whole(sequence: u64, expected: u64) -> bool {
    sequence == expected
}

/// A page that moves nothing would be asked for again without end.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> moved(from, at)))]
pub(super) fn has_moved(from: u64, at: u64) -> bool {
    from != at
}
