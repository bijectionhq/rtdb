//! Composition laws for the decisions used by the six production callers.

use crate::{apply_step, schema_step, segments_step};
use vstd::prelude::*;

verus! {

/// Every admitted kind fits the side-index alphabet. Only the length
/// limit can keep that same byte sequence from naming an index.
fn kind_as_index(name: &[u8]) {
    if crate::names::names_kind(name) {
        let index = crate::names::names_index(name);
        assert forall|i: int| 0 <= i < name@.len() implies crate::names::in_index(#[trigger] name@[i]) by {
            assert(crate::names::in_kind(name@[i]));
        }
        assert(index == (name@.len() <= 256));
    }
}

/// A segment that has ended stays ended.
proof fn an_ended_segment_stays_ended(end: Option<i64>, at: i64, later: i64)
    requires segments_step::ended(end, at), at <= later,
    ensures segments_step::ended(end, later),
{
}

/// A block that holds an instant of a range is never skipped by a read of that range.
proof fn a_block_with_an_instant_of_a_range_meets_it(first: i64, last: Option<i64>, from: i64, to: Option<i64>, at: i64)
    requires segments_step::holds(first, last, at), segments_step::holds(from, to, at),
    ensures
        !segments_step::ended(to, from),
        !segments_step::ended(to, first),
        !segments_step::ended(last, from),
{
}

/// Of two segments that touch, one at most holds an instant.
proof fn touching_segments_share_no_instant(first: i64, edge: i64, last: Option<i64>, at: i64)
    ensures !(segments_step::holds(first, Some(edge), at) && segments_step::holds(edge, last, at)),
{
}

/// The segment that joins two touching ones holds what either of them held, as a mark over both would say.
proof fn joined_segments_hold_what_either_held(first: i64, edge: i64, last: Option<i64>, at: i64)
    requires first <= edge, !segments_step::ended(last, edge),
    ensures
        apply_step::any_of(
            Some(segments_step::holds(first, Some(edge), at)),
            Some(segments_step::holds(edge, last, at)),
        ) == Some(segments_step::holds(first, last, at)),
{
}

/// A mark does not depend on the order of the rows or on how a page groups them.
proof fn a_mark_ignores_order_and_grouping(one: Option<bool>, other: Option<bool>, last: Option<bool>)
    ensures
        apply_step::any_of(one, other) == apply_step::any_of(other, one),
        apply_step::any_of(apply_step::any_of(one, other), last) == apply_step::any_of(one, apply_step::any_of(other, last)),
{
}

/// No later row changes a true mark, and a false one says that every row was false.
proof fn a_settled_mark_stays(mark: Option<bool>, row: Option<bool>)
    ensures
        mark == Some(true) ==> apply_step::any_of(mark, row) == Some(true),
        apply_step::any_of(mark, row) == Some(false) <==> mark == Some(false) && row == Some(false),
{
    match (mark, row) {
        (Some(true), _) | (_, Some(true)) => {}
        (Some(false), Some(false)) => {}
        (None, _) | (_, None) => {}
    }
}

/// The redacted leg comes after the two legs that every schema has, and leaves the put leg its own type id.
proof fn the_redacted_leg_is_last(has_put: bool)
    ensures
        schema_step::last_tag(has_put) > 1,
        has_put ==> schema_step::last_tag(has_put) > 2,
        schema_step::last_tag(true) != schema_step::last_tag(false),
{
}

}
