//! Which batch a barrier belongs to, and what the in-memory log charges and refuses.
//!
//! `verification/verus/w30_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A sum that stops at the end of its range.
pub open spec fn charge(elapsed: int, cost: int) -> int {
    if elapsed + cost > u64::MAX { u64::MAX as int } else { elapsed + cost }
}

}

/// Whether a ticket opened its batch, so that the batch still lacks its completion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> first == last))]
pub(super) fn opens_batch(first: u64, last: u64) -> bool {
    first == last
}

/// Whether the barrier that was issued is the one of the batch from `first` to `last`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> issued == Some((first, last))))]
pub(super) fn issues_barrier(issued: Option<(u64, u64)>, first: u64, last: u64) -> bool {
    match issued {
        Some((from, to)) => from == first && to == last,
        None => false,
    }
}

/// The batches committed after one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    committed < usize::MAX ==> out == committed + 1,
    committed == usize::MAX ==> out == usize::MAX,
))]
pub(super) fn committed_after(committed: usize) -> usize {
    if committed < usize::MAX { committed + 1 } else { usize::MAX }
}

/// Whether the in-memory log can take a batch. It stages one at a time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !staged))]
pub(super) fn may_stage(staged: bool) -> bool {
    !staged
}

/// The time that has passed after an operation of `cost`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == charge(elapsed as int, cost as int)))]
pub(super) fn charged(elapsed: u64, cost: u64) -> u64 {
    if elapsed <= u64::MAX - cost { elapsed + cost } else { u64::MAX }
}

/// The barriers asked for after one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == charge(calls as int, 1)))]
pub(super) fn calls_after(calls: u64) -> u64 {
    if calls < u64::MAX { calls + 1 } else { u64::MAX }
}

/// Whether the fault that a test planted meets this barrier.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> fails_on == Some(call)))]
pub(super) fn injects_fault(fails_on: Option<u64>, call: u64) -> bool {
    match fails_on {
        Some(planted) => planted == call,
        None => false,
    }
}
