// Which log segments a writer lets go (`rtdb_writer` `FlushWriter::drop_prepared_segments`), and that the sweep below a purged
// segment (`rtdb_reclaim_ledger::collection::retirement`) agrees with it.
use crate::drop_scope::{Boundary, JournalledKey, drop_end, drop_through, journalled_drop, needed_by_no_one, owed_outside, withheld};
use crate::retirement::{SegmentExtent, SegmentRetirementState, settles_before_barrier};
use vstd::prelude::*;

verus! {

/// Nothing that a reader or a recovery can still need is dropped: a journalled segment goes only where the root holds all
/// its records and a suspension has read them.
pub fn a_needed_segment_is_never_owed(settled: bool, in_tail: bool, end: u64, covered: u64, read: u64)
{
    let limit = drop_end(covered, read);
    let owed = owed_outside(settled, in_tail, end, limit);
    assert(owed ==> needed_by_no_one(end, covered, read));
}

/// The sweep below a purged segment keeps the key of every journalled segment that is still needed.
pub fn a_needed_segment_is_withheld_from_the_sweep(base: u64, end: u64, covered: u64, read: u64, barrier_base: u64)
{
    let limit = drop_end(covered, read);
    let kept = withheld(base, end, limit, barrier_base);
    assert(!needed_by_no_one(end, covered, read) ==> kept);
}

/// A journalled drop that the sweep settles was not withheld from it, so no row is settled whose key the sweep kept.
pub fn the_sweep_settles_no_withheld_segment(
    state: SegmentRetirementState<u64>, extent: SegmentExtent, barrier_base: u64, limit: u64,
)
{
    let settles = settles_before_barrier(state, extent, barrier_base, limit);
    let kept = withheld(extent.base, extent.end, limit, barrier_base);
    assert(!(settles && kept));
}

/// The writer's own tail loses only segments that nobody needs, and the log then begins right after a root that the
/// register keeps.
pub fn the_tail_drop_ends_at_a_protected_root(published: bool, boundaries: &[Boundary], covered: u64, read: u64)
{
    let limit = drop_end(covered, read);
    let through = drop_through(published, boundaries, limit);
    assert(through matches Some(end) ==> needed_by_no_one(end, covered, read)
        && exists|i: int| 0 <= i < boundaries@.len() && (#[trigger] boundaries@[i]).end == end && boundaries@[i].protected);
}

/// A segment whose key no home holds, or that is already being destroyed, is never sent a new drop.
pub fn only_a_live_key_is_dropped(key: JournalledKey, walked: bool, parked: bool, in_checkpoint: bool)
{
    let step = journalled_drop(key, walked, parked, in_checkpoint);
    assert(!(key is Live) ==> step is Stop || step is Follow);
}

}
