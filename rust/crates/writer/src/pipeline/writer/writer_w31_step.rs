//! The count of overtaken checkpoints, and when residency hears of a backlog.
//!
//! `verification/verus/w31_c06_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn counted(attempt: usize) -> int {
    if attempt < usize::MAX { attempt + 1 } else { usize::MAX as int }
}

}

/// The attempt after one that a write overtook. The largest number stays, and is past every limit but itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == counted(attempt)))]
pub(super) fn next_attempt(attempt: usize) -> usize {
    if attempt < usize::MAX { attempt + 1 } else { usize::MAX }
}

/// Whether residency hears of the backlog of compaction. One that it already heard of does not wake it again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> behind && !was_behind))]
pub(super) fn backlog_began(behind: bool, was_behind: bool) -> bool {
    behind && !was_behind
}
