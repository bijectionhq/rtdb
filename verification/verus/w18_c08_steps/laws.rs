//! Composition laws for the decisions used by the six production callers.

use crate::{answer_step, read_step, suspension_step};
use vstd::prelude::*;

verus! {

/// The statement over a page that shows its owner's counters never opens for a page that does not.
proof fn a_mark_tells_whether_counters_are_shown(one: bool, other: bool)
    ensures answer_step::counters_mark(one) == answer_step::counters_mark(other) <==> one == other,
{
}

/// A watermark that moved on forgets every receipt that it had forgotten before, and those that are forgotten without one.
proof fn a_later_watermark_forgets_no_less(earlier: Option<i64>, later: i64, issued: i64)
    requires
        earlier matches Some(through) ==> through <= later,
        issued <= suspension_step::forgotten_through(earlier),
    ensures issued <= suspension_step::forgotten_through(Some(later)),
{
}

/// The weight of a table does not depend on the order in which its leaves were read.
proof fn weights_ignore_the_order_of_leaves(weight: int, one: int, other: int)
    requires 0 <= weight, 0 <= one, 0 <= other,
    ensures
        read_step::capped(read_step::capped(weight + one) + other)
            == read_step::capped(read_step::capped(weight + other) + one),
{
}

/// Once a page fits, no eviction makes it need another one.
proof fn an_eviction_never_costs_room(used: int, left: int, page: int, limit: int)
    requires left <= used, !read_step::overfull(used, page, limit),
    ensures !read_step::overfull(left, page, limit),
{
}

/// Decoded pages that fill the whole share that `decoded_share` promises leave as much again to the reads.
proof fn a_full_share_leaves_room_for_reads(share: int, wanted: int, limit: int)
    requires 2 * share <= limit, wanted <= share,
    ensures !read_step::overfull(share, wanted, limit),
{
}

}
