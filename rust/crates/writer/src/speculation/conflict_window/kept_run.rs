//! Whether the decisions kept in the window follow one another without a gap. `verification/verus/kept_run` mounts this file.
//!
//! A read moves forward over the kept decisions because it was checked against each of them. One that is missing or out of
//! order was not checked, so the read could miss a write that it conflicts with.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Generation exhaustion must never resurrect a discarded mark.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> current == u64::MAX,
        out matches Some(next) ==> next == current + 1,
))]
pub(super) fn successor(current: u64) -> Option<u64> {
    current.checked_add(1)
}

/// A suffix stays available only while it fits both bounds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (count <= max_count && bytes <= max_bytes),
))]
pub(super) fn evict(count: usize, bytes: u64, max_count: usize, max_bytes: u64) -> bool {
    count > max_count || bytes > max_bytes
}

/// Exactly the positions in (from, through] of this generation must fit in a deque index.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> (same_generation && from <= through && through - from <= usize::MAX),
        out matches Some(count) ==> from + count == through,
))]
pub(super) fn required_count(same_generation: bool, from: u64, through: u64) -> Option<usize> {
    if !same_generation || through < from || through - from > usize::MAX as u64 {
        None
    } else {
        Some((through - from) as usize)
    }
}

/// Never shorten the checked suffix to account for evictions.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> count <= end,
        out matches Some(start) ==> start + count == end,
))]
pub(super) fn suffix_start(end: usize, count: usize) -> Option<usize> {
    if count > end { None } else { Some(end - count) }
}

/// A walk over the positions of kept decisions, from the position that a snapshot was taken at.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct KeptRun {
    /// The last position of the walk, or nothing once a decision did not follow the one before it.
    end: Option<u64>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The end of a walk after one more decision, at `position`.
// lean-link: kept_run = RTDB.Writer.KeptRun.nextPosition
pub(super) open spec fn after(end: Option<u64>, position: u64) -> Option<u64> {
    match end {
        Some(at) => if position == at + 1 { Some(position) } else { None },
        None => None,
    }
}

impl KeptRun {
    pub(super) closed spec fn at(self) -> Option<u64> { self.end }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl KeptRun {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == Some(position)))]
    pub(super) fn from(position: u64) -> Self { Self { end: Some(position) } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.at() == after(self.at(), position)))]
    pub(super) fn then(self, position: u64) -> Self {
        let end = match self.end {
            Some(at) => if at < position && position - at == 1 { Some(position) } else { None },
            None => None,
        };
        Self { end }
    }

    /// Whether every decision followed the one before it and the last one is at `position`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.at() == Some(position))))]
    pub(super) fn reaches(self, position: u64) -> bool {
        match self.end {
            Some(at) => at == position,
            None => false,
        }
    }

    /// Return the original history only after checking its last position and every gap.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is Some <==> self.at() == Some(through),
            out matches Some(kept) ==> kept == history,
    ))]
    pub(super) fn finish<H>(self, through: u64, history: H) -> Option<H> {
        if self.reaches(through) { Some(history) } else { None }
    }
}
