//! Composition laws for writer turns, keeper identity, spatial reservations and typed reads.

use crate::{expiry_step, keepers_step, on_writer_step, spatial_sought, staged_admission};
use vstd::prelude::*;

verus! {

fn a_released_seat_follows_standing(ended: bool) {
    let before = on_writer_step::needs_hygiene(Some(()));
    let after = on_writer_step::seat_after_hygiene(None::<()>, ended);
    assert(before);
    assert(after is Ended <==> ended);
    assert(after is Wake <==> !ended);
}

fn the_act_error_precedes_a_park_error(act: u64, park: u64) {
    let outcome = on_writer_step::park_result(Err(park));
    let finished = on_writer_step::finish(Err::<u64, u64>(act), outcome);
    assert(finished == Err(on_writer_step::Failure::Act(act)));
}

/// One more accuracy class adds two ranges per cell in both the raw and joined arrays.
fn each_new_level_reserves_two_ranges_per_cell(known: usize)
    requires known < 15,
{
    let (room, bytes) = spatial_sought::query_reservation(known);
    let (next_room, next_bytes) = spatial_sought::query_reservation(known + 1);
    assert(next_room == room + 2 * spatial_sought::MAX_QUERY_CELLS) by {
        assert(2 * 128 * ((known + 1) + 1 + 28) == 2 * 128 * (known + 1 + 28) + 2 * 128) by (nonlinear_arith);
    };
    assert(next_bytes == bytes + 2 * 16 * (next_room - room)) by {
        assert(2 * next_room * 16 == 2 * room * 16 + 2 * 16 * (next_room - room)) by (nonlinear_arith);
    };
}

/// On overflow the shape charge saturates while the staged counter refuses the field.
/// A charge exactly at the limit is still accepted.
fn spatial_and_staged_reservations_agree_on_overflow(retained: usize) {
    let shape = spatial_sought::shape_bytes(retained);
    let keys = spatial_sought::MAX_SHAPE_CELLS * 8;
    let staged = staged_admission::charge_bytes(Some(retained), keys, usize::MAX);
    proof {
        assert((staged is None) == (retained + keys > usize::MAX));
        match staged {
            Some(total) => { assert(total == shape); },
            None => { assert(shape == usize::MAX); },
        }
    }
}

proof fn one_certificate_cannot_name_two_homes(cert: Option<&[u8]>, first: Seq<u8>, second: Seq<u8>)
    requires keepers_step::in_scope(cert, first), keepers_step::in_scope(cert, second),
    ensures keepers_step::agrees(first, second),
{
}

proof fn only_a_selected_invalid_address_refuses(admitted: Option<bool>, place: usize, id: usize)
    ensures
        (expiry_step::decision(admitted, place, id) is Malformed
            <==> expiry_step::selected(admitted) && !expiry_step::addressable(place, id)),
        (expiry_step::decision(admitted, place, id) is Keep
            <==> expiry_step::selected(admitted) && expiry_step::addressable(place, id)),
{
}

fn selected_expiry_keeps_its_address_or_refuses<P, I>(place: P, id: I, bytes: usize, width: usize) {
    let plan = expiry_step::entry_plan(Some(true), bytes, width);
    let taken = expiry_step::take_address(plan, place, id);
    assert(taken is Err <==> (bytes > u16::MAX || width == 0));
    assert(taken is Ok ==> taken == Ok(Some((place, id))));
}

fn charging_the_parts_preserves_the_budget(prior: usize, first: usize, second: usize, limit: usize) {
    let mid = staged_admission::charge_bytes(Some(prior), first, limit);
    let end = staged_admission::charge_bytes(mid, second, limit);
    let reverse = staged_admission::charge_bytes(Some(prior), second, limit);
    let other = staged_admission::charge_bytes(reverse, first, limit);
    assert(end == other);
    assert(end is Some <==> prior + first + second <= limit);
    assert(end matches Some(total) ==> total == prior + first + second);
    assert(mid is None ==> end is None);
}

}
