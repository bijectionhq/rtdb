//! Composition laws for the decisions of the family directory, the lifecycle desk and the table catalog.

use crate::{operations_w29_step, publish_w29_step, swap_w29_step};
use vstd::prelude::*;

verus! {





/// Whoever takes a file later does not move the end of its life.
proof fn a_file_leaves_once(removed: Option<u64>, first: u64, later: u64)
    ensures
        publish_w29_step::first_taken(Some(publish_w29_step::first_taken(removed, first)), later)
            == publish_w29_step::first_taken(removed, first),
{
}

/// A rewrite after a flush leaves the table flushed through the end of that flush.
proof fn a_rewrite_keeps_what_was_flushed(tail: Option<u64>, flushed: u64)
    ensures
        publish_w29_step::flushed_to(None, publish_w29_step::flushed_to(tail, flushed))
            == publish_w29_step::flushed_to(tail, flushed),
{
}

/// A run that repeats the last write of an attach finds it recorded, and writes nothing over it.
proof fn a_recorded_attach_is_not_written_again(placed: bool)
    ensures
        operations_w29_step::closed_as(operations_w29_step::Register::Attaching, true, placed) is Record,
        operations_w29_step::closed_as(operations_w29_step::Register::Attached, true, true) is Recorded,
        !(operations_w29_step::closed_as(operations_w29_step::Register::Attached, true, placed) is Record),
{
}

}
