//! Composition laws for the decisions used by the five production callers.

use crate::{codec_step, cut_step};
use vstd::prelude::*;

verus! {

fn pruning_frontiers_follow_a_tail(before_tail: usize, after_tail: usize)
    requires after_tail <= before_tail,
{
    let tail = codec_step::has_tail(before_tail);
    let frontiers = codec_step::has_tail(after_tail);
    assert(frontiers ==> tail);
}

fn an_entry_without_pages_is_never_read(maximum: usize) {
    let refused = codec_step::paged_fault(0, maximum);
    assert(refused);
}

fn placement_section_round_trip(count: usize, bytes: usize)
    requires count == 0 <==> bytes == 0,
{
    let wrote = codec_step::is_counted(count);
    let read = codec_step::has_tail(bytes);
    assert(wrote == read);
}

/// While one cut is in flight, as much again can stay unpublished as the cut took.
proof fn a_cut_leaves_room_for_another(unpublished: u64)
    requires unpublished >= 2,
    ensures 0 < cut_step::half(unpublished), 2 * cut_step::half(unpublished) <= unpublished,
{
}

/// An index that owes a cut still owes it when it has grown or aged.
proof fn a_cut_that_is_due_stays_due(live: u64, more: u64, bytes: u64, aged: bool, older: bool)
    requires cut_step::due(live, bytes, aged), live <= more, aged ==> older,
    ensures cut_step::due(more, bytes, older),
{
}

/// A cut that lies before no file of a table lies before none at a later position either.
proof fn a_later_cut_precedes_no_more_files(holds_rows: bool, flushed: Option<u64>, through: u64, later: u64)
    requires !cut_step::behind(holds_rows, flushed, through), through <= later,
    ensures !cut_step::behind(holds_rows, flushed, later),
{
}





}
