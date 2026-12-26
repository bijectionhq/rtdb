//! Composition laws for the decisions used by the five production callers.

use crate::{decide_w29_step, epochs_w29_step, routes_step, segment_log_w29_step, sql_time_w29_step};
use vstd::prelude::*;

verus! {

/// A cursor that really expired has no next entry at the floor, so a journal never says both.
proof fn an_expired_cursor_is_not_followed_by_the_floor(same_pool: bool, after: u64, floor: u64)
    requires routes_step::expiry_valid_spec(same_pool, after, floor),
    ensures !routes_step::position_follows_spec(after, floor),
{
}

/// An event of a route is its first claim or a later move, or it has no route at all.
proof fn a_generation_is_a_claim_or_a_move(generation: u64)
    ensures
        routes_step::route_assigned_spec(generation)
            <==> routes_step::claim_valid_spec(generation, true) || routes_step::move_generation_spec(generation),
        !(routes_step::claim_valid_spec(generation, true) && routes_step::move_generation_spec(generation)),
{
}

/// What stands in the journal as an event of the pool is never an event of a route.
proof fn a_pool_event_assigns_no_route(unnamed: bool, generation: u64, same_pool: bool)
    requires routes_step::pool_event_spec(unnamed, generation, same_pool),
    ensures !routes_step::route_assigned_spec(generation),
{
}

/// A mark that a snapshot covers stays covered by each later snapshot.
proof fn a_later_snapshot_covers_the_mark(same_pool: bool, position: u64, covered: u64, later: u64)
    requires routes_step::pool_mark_spec(same_pool, position, covered), covered <= later,
    ensures routes_step::pool_mark_spec(same_pool, position, later),
{
}

/// The same instant is read from two clocks that differ by their offsets.
proof fn an_instant_does_not_depend_on_its_offset(local: int, east: int, shift: int)
    ensures sql_time_w29_step::utc_of(local + shift, east + shift) == sql_time_w29_step::utc_of(local, east),
{
}

/// Reading a region always goes on in the text.
proof fn a_region_moves_the_end(end: int, name: int)
    requires 0 <= name,
    ensures sql_time_w29_step::region_end(end, name) >= end + 2,
{
}

/// A frequency that a corpus can hold keeps its counter.
proof fn a_possible_frequency_is_held(frequency: int, documents: int)
    requires epochs_w29_step::possible_frequency(frequency, documents),
    ensures epochs_w29_step::stays(frequency), epochs_w29_step::stays(documents),
{
}

/// Of two known clocks at most one is ahead, so a place and its partition never both refuse the other.
proof fn clocks_are_not_ahead_of_each_other(one: Option<i64>, other: Option<i64>)
    requires epochs_w29_step::later(one, other),
    ensures !epochs_w29_step::later(other, one),
{
}

/// Where a zero is published exactly for a zero, equal zeros carry over to the next publication.
proof fn zero_boundaries_chain(first: int, second: int, third: int)
    requires epochs_w29_step::same_zero(first, second), epochs_w29_step::same_zero(second, third),
    ensures epochs_w29_step::same_zero(first, third),
{
}

/// The masking end of a head is never above the end that the head names, and lowering it again changes nothing.
proof fn a_masking_end_is_settled(last: u64, target: u64)
    ensures
        segment_log_w29_step::earlier(last, target) <= target,
        segment_log_w29_step::earlier(segment_log_w29_step::earlier(last, target), target)
            == segment_log_w29_step::earlier(last, target),
{
}

/// A guard for an absent row and one for a present row never both hold, and one for a written row needs a present one.
proof fn guards_of_one_row_agree(found: bool, at_basis: bool)
    ensures
        decide_w29_step::stands(decide_w29_step::Expected::Absent, found, at_basis)
            != decide_w29_step::stands(decide_w29_step::Expected::Present, found, at_basis),
        decide_w29_step::stands(decide_w29_step::Expected::Written, found, at_basis)
            ==> decide_w29_step::stands(decide_w29_step::Expected::Present, found, at_basis),
{
}

}
