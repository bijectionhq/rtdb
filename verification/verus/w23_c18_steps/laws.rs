//! Composition laws for the production decisions mounted by this area.

use crate::{fence_rebuild_step, files_step, judgment_step, pg_type_step, projection_step, receipt_step, ship_step};
use vstd::prelude::*;

verus! {

/// One full chunk and the next object share the same exclusive and inclusive boundary.
fn a_chunk_and_the_following_append_share_one_boundary(base: u64, end: u64)
    requires 0 < base, base + 16 <= end,
{
    match ship_step::extent(base, end, u64::MAX) {
        Some(mut rest) => {
            let first = ship_step::take_chunk(&mut rest);
            assert(first == Some((base, (base + 15) as u64)));
            let next = ship_step::take_chunk(&mut rest);
            match ship_step::supply(next, Some(16u64)) {
                ship_step::Supply::Chunk((start, last), offset) => {
                    assert(start == base + offset && start <= last <= end);
                },
                _ => assert(false),
            }
        },
        None => assert(false),
    }
}

fn a_manifest_needs_a_matching_end(slot: Option<u64>, returned: Option<u64>) {
    let status = ship_step::supply(slot, returned);
    assert(status is Complete <==> slot is None && returned is None);
    assert((status is Missing || status is Extra) <==> (slot is Some) != (returned is Some));
}

proof fn bounded_reservation_covers_each_selected_position(row: usize, len: usize, limit: usize)
    requires projection_step::in_bounds(row, len), projection_step::in_bounds(row, limit),
    ensures projection_step::in_bounds(row, projection_step::bounded(len, limit)),
{
}

proof fn frameless_comparison_requires_retirement_at_the_same_seat(history: bool, key: bool, retired: bool)
    requires receipt_step::comparable_spec(false, retired),
        receipt_step::seat_spec(history, key) is Matched,
    ensures retired, history, key,
        receipt_step::seat_spec(false, key) is ForeignHistory,
        receipt_step::seat_spec(history, false) is WrongKey,
{
}

proof fn assigned_census_time_survives_a_second_observation(grant: Option<i64>, at: i64, floor: i64)
    ensures judgment_step::census_time_spec(grant, judgment_step::census_time_spec(grant, at, floor), floor)
        == judgment_step::census_time_spec(grant, at, floor),
{
}

proof fn retirement_bounds_a_grant_without_rejudging_it(grant: i64, assigned: Option<i64>, head: i64, floor: i64, bound: i64)
    ensures ({
        let clock = judgment_step::binding_clock_spec(assigned, head);
        let census = judgment_step::census_time_spec(Some(grant), clock, floor);
        let mint = judgment_step::mint_clock_spec(census, Some(bound));
        census == grant && mint >= grant && mint >= bound && (mint == grant || mint == bound)
    }),
{
}

proof fn draining_two_homes_in_either_order_gives_the_same_prefix(a: u64, b: u64, c: u64)
    ensures fence_rebuild_step::frontier(fence_rebuild_step::frontier(a, b), c)
        == fence_rebuild_step::frontier(fence_rebuild_step::frontier(a, c), b),
{
}

proof fn tied_cursors_consume_both_sides_once(id: u128, damaged: bool)
    ensures
        fence_rebuild_step::first_key(Some(id), Some(id)) == Some(id),
        fence_rebuild_step::at_front(Some(id), Some(id)),
        fence_rebuild_step::belongs(fence_rebuild_step::at_front(Some(id), Some(id)), damaged),
{
}

proof fn an_unenrolled_damaged_head_precedes_a_later_enrollment(head: u128, later: u128)
    requires head < later,
    ensures
        fence_rebuild_step::first_key(Some(later), Some(head)) == Some(head),
        !fence_rebuild_step::at_front(Some(later), Some(head)),
        fence_rebuild_step::belongs(false, true),
{
}

proof fn a_producer_word_retains_both_halves(space: Seq<u8>, at: int)
    requires 0 <= at, at + 8 <= space.len(),
    ensures
        files_step::word64(space, at) / 4294967296 == files_step::word32(space, at),
        files_step::word64(space, at) % 4294967296 == files_step::word32(space, at + 4),
{
    assert(0 <= files_step::word32(space, at + 4) < 4294967296);
}


proof fn every_catalog_array_identifies_its_element(element: i32, array: i32)
    requires pg_type_step::array_for(element) == Some(array),
    ensures pg_type_step::element_of(array) == Some(element),
{
}

proof fn an_empty_list_preserves_the_prepared_array(array: i32, element: i32)
    requires pg_type_step::element_of(array) == Some(element),
    ensures
        pg_type_step::array_for(element) == Some(array),
        pg_type_step::accepts(false, false, false, pg_type_step::element_of(array) is Some, true),
{
}

}
