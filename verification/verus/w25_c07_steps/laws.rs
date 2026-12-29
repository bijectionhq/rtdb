//! Composition laws for the decisions used by the five production callers.

use crate::{driver_step, key_bucket_step, population_step, scope_step, total_basis_step};
use vstd::prelude::*;

verus! {

/// The path of a range that holds a cell is one that its first and its last cell both start with.
fn the_path_of_a_range_leads_to_both_its_bounds(first: u64, end: u128, by_cells: bool)
    requires first < end <= 18_446_744_073_709_551_616,
{
    let last = scope_step::last_cell(first, end);
    assert(last is Some);
    if let Some(last) = last {
        let shared = scope_step::shared_levels(first, last, scope_step::path_levels(by_cells));
        assert(scope_step::together(first, last, shared as int));
        assert(first == last ==> shared == if by_cells { 32u32 } else { 16u32 });
    }
}

/// What a path keeps of one range and then of the next is a start of both.
proof fn a_shared_start_narrows(one: Seq<u8>, two: Seq<u8>, three: Seq<u8>, held: int, kept: int)
    requires
        scope_step::same_start(one, two, held),
        scope_step::same_start(two, three, kept),
        kept <= held,
    ensures scope_step::same_start(one, three, kept),
{
}

proof fn colons_never_decrease(bytes: Seq<u8>, one: int, other: int)
    requires 0 <= one <= other,
    ensures key_bucket_step::colons(bytes, one) <= key_bucket_step::colons(bytes, other),
    decreases other,
{
    reveal(key_bucket_step::colons);
    if one < other {
        colons_never_decrease(bytes, one, other - 1);
    }
}

proof fn a_later_part_follows_more_colons(bytes: Seq<u8>, before: int, one: (int, int), other: (int, int))
    requires
        key_bucket_step::is_part(bytes, before, one.0, one.1),
        key_bucket_step::is_part(bytes, before, other.0, other.1),
    ensures one.0 >= other.0,
{
    reveal(key_bucket_step::colons);
    if one.0 < other.0 {
        colons_never_decrease(bytes, one.0, other.0 - 1);
    }
}

/// An ARN names at most one region.
proof fn a_part_of_an_arn_is_at_one_place(bytes: Seq<u8>, before: int, one: (int, int), other: (int, int))
    requires
        key_bucket_step::is_part(bytes, before, one.0, one.1),
        key_bucket_step::is_part(bytes, before, other.0, other.1),
    ensures one == other,
{
    a_later_part_follows_more_colons(bytes, before, one, other);
    a_later_part_follows_more_colons(bytes, before, other, one);
}

/// Time alone never takes a lapsed member back.
proof fn a_lapsed_member_stays_lapsed(expires_at: i64, now: i64, later: i64, draining: bool)
    requires
        now <= later,
        population_step::stands(false, expires_at <= now, draining) is Lapsed,
    ensures population_step::stands(false, expires_at <= later, draining) is Lapsed,
{
}

/// The two readings of the log around a census have no order.
fn a_census_stands_under_one_version_either_way(before: Option<u64>, after: Option<u64>) {
    let forth = population_step::stood_through(before, after);
    let back = population_step::stood_through(after, before);
    assert(forth == back);
}

/// A total that is followed again from the clock it was read at keeps that clock.
fn a_followed_total_keeps_its_clock(frame: Option<i64>, cut: i64, later: i64) {
    let clock = total_basis_step::clock_of(frame, cut);
    let again = total_basis_step::clock_of(Some(clock), later);
    assert(again == clock);
}

/// A reservation of another node learns nothing of what is open here.
fn a_foreign_reservation_learns_nothing(held: Option<u64>) {
    let answer = driver_step::attaching(false, held);
    let blind = driver_step::attaching::<u64>(false, None);
    assert(answer == blind);
}

}
