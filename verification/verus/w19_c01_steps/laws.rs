//! Composition laws for the decisions used by the five production callers.

use vstd::prelude::*;

verus! {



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
