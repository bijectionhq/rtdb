//! Which log segments a writer may let go, and which it holds back.
//!
//! `verification/verus/drop_scope` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the key homes hold for a segment that the journal lists.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JournalledKey {
    /// No home holds a row for the key. The row may still be on its way.
    Missing,
    /// At least one home destroyed the key.
    Destroyed,
    Live,
}

/// How the writer goes on with a segment that the journal lists.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum JournalledDrop {
    /// Leave this segment and every newer one to a later pass.
    Stop,
    /// Send nothing. Only follow the key that is already being destroyed.
    Follow,
    /// Drop the segment as the predecessor walk opened it.
    Walked,
    /// Drop the segment, whose genesis the checkpoint carries.
    Checkpoint,
    /// Drop the segment as its keepers were recorded.
    Recorded,
}

/// Where one of the writer's older segments ends and the next one begins. `protected` says that the register keeps a root
/// at `end`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct Boundary {
    pub end: u64,
    pub protected: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The log may begin after `boundary`: its records may go, and a recovery finds the root there that says what the first
/// kept record may use.
pub(super) open spec fn may_begin_after(boundary: Boundary, drop_end: u64) -> bool {
    boundary.protected && boundary.end <= drop_end
}

/// A reader opens the newest root and reads the log from there, and so does a recovery. A suspension reads every record
/// before it goes. So the records through `end` may go where the root holds them and the suspension has read them.
pub open spec fn needed_by_no_one(end: u64, covered: u64, read: u64) -> bool {
    end <= covered && end <= read
}

pub open spec fn withheld_from(base: u64, end: u64, drop_end: u64, barrier_base: u64) -> bool {
    end > drop_end || base >= barrier_base
}

} // verus!

/// The last position whose records may go: `covered` is the end of the root's checkpoint, and `read` the end of what a
/// suspension has read.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        needed_by_no_one(out, covered, read),
        forall|end: u64| end <= out <==> #[trigger] needed_by_no_one(end, covered, read),
))]
pub(super) fn drop_end(covered: u64, read: u64) -> u64 {
    if covered < read { covered } else { read }
}

/// The end of the last segment that the writer drops from its own tail, whose `boundaries` go up. `published` says that the
/// drop rests on a root that this writer published.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match out {
        Some(end) => published && exists|i: int| {
            &&& 0 <= i < boundaries@.len()
            &&& (#[trigger] boundaries@[i]).end == end
            &&& may_begin_after(boundaries@[i], drop_end)
            &&& forall|j: int| i < j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end)
        },
        None => !published
            || forall|j: int| 0 <= j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end),
    },
))]
pub(super) fn drop_through(published: bool, boundaries: &[Boundary], drop_end: u64) -> Option<u64> {
    if !published { return None; }
    let mut at = boundaries.len();
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            published,
            at <= boundaries@.len(),
            forall|j: int| at <= j < boundaries@.len() ==> !may_begin_after(#[trigger] boundaries@[j], drop_end),
        decreases at,
    ))]
    while at > 0 {
        at -= 1;
        let boundary = boundaries[at];
        if boundary.protected && boundary.end <= drop_end { return Some(boundary.end); }
    }
    None
}

/// Whether the journal still owes the drop of a segment that the writer's own tail does not list.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!settled && !in_tail && end <= drop_end)))]
pub(super) fn owed_outside(settled: bool, in_tail: bool, end: u64, drop_end: u64) -> bool {
    !settled && !in_tail && end <= drop_end
}

/// Whether the sweep of the keys below a purged segment must keep this journalled segment's key. It may still hold needed
/// records past `drop_end`, or it starts at the purged segment or above, where the sweep decides nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == withheld_from(base, end, drop_end, barrier_base)))]
pub(super) fn withheld(base: u64, end: u64, drop_end: u64, barrier_base: u64) -> bool {
    end > drop_end || base >= barrier_base
}

/// `walked` says that the predecessor walk opened the segment, `parked` that it is the parked segment, and `in_checkpoint`
/// that the checkpoint carries its genesis. A parked segment that the walk did not open got its key row after the walk,
/// and a later walk opens it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Stop <==> key is Missing || (key is Live && !walked && parked),
        out is Follow <==> key is Destroyed,
        out is Walked <==> key is Live && walked,
        out is Checkpoint <==> key is Live && !walked && !parked && in_checkpoint,
))]
pub(super) fn journalled_drop(key: JournalledKey, walked: bool, parked: bool, in_checkpoint: bool) -> JournalledDrop {
    match key {
        JournalledKey::Missing => JournalledDrop::Stop,
        JournalledKey::Destroyed => JournalledDrop::Follow,
        JournalledKey::Live => if walked {
            JournalledDrop::Walked
        } else if parked {
            JournalledDrop::Stop
        } else if in_checkpoint {
            JournalledDrop::Checkpoint
        } else {
            JournalledDrop::Recorded
        },
    }
}

#[cfg(test)]
mod tests {
    use super::{Boundary, drop_through};

    #[test]
    fn a_limit_below_the_protected_boundary_does_not_move_the_floor_to_an_unprotected_one() {
        let tail = [Boundary { end: 10, protected: false }, Boundary { end: 20, protected: true }];
        assert_eq!(drop_through(true, &tail, 20), Some(20));
        assert_eq!(drop_through(true, &tail, 19), None);
        assert_eq!(drop_through(false, &tail, 20), None);
        let tail = [Boundary { end: 10, protected: true }, Boundary { end: 20, protected: true }, Boundary { end: 30, protected: false }];
        assert_eq!(drop_through(true, &tail, 30), Some(20));
        assert_eq!(drop_through(true, &tail, 15), Some(10));
    }
}
