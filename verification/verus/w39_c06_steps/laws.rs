//! Composition laws for the decisions used by the six production callers.

use crate::{range_step, region_recovery_w39_step};
use vstd::prelude::*;

verus! {

fn a_search_has_one_part_in_a_node(shared: u32, depth: u32, at: i64, lo: i64) -> (left: bool)
    ensures left <==> shared > depth,
{
    match range_step::place(shared, depth, at, lo) {
        range_step::Place::Below => range_step::goes_left(shared, depth),
        range_step::Place::Before | range_step::Place::After => false,
    }
}

/// An order that is given again later never takes time from the reader.
proof fn a_later_order_never_ends_a_grant_earlier(one: i64, other: i64, length: i64)
    requires one <= other,
    ensures region_recovery_w39_step::end_of(one, length) <= region_recovery_w39_step::end_of(other, length),
{
}

}
