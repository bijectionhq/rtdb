//! Laws over request labels and gate occupancy, the row counts of a join input and the heights of two numbers.

use crate::{
    join_step::{fits, stored},
    lanes::{Lanes, TrafficLane, parse_label, spells},
    number::{Number, height, heights},
    scalar_order::{int_order, reverse_order},
};
use vstd::prelude::*;

verus! {

/// The wire constants have distinct lengths. A matching request still needs a place in its own lane.
fn a_request_takes_only_the_lane_it_spells(
    gate: &mut Lanes, raw: &[u8], interactive: &[u8], bulk: &[u8], background: &[u8],
) -> (out: Option<TrafficLane>)
    requires
        old(gate).sound(),
        interactive@.len() == 11, bulk@.len() == 4, background@.len() == 10,
    ensures
        final(gate).sound(),
        out is None ==> *final(gate) == *old(gate),
        out matches Some(lane) ==> final(gate).moves(*old(gate), lane, 1),
        (out == Some(TrafficLane::Interactive)) <==> spells(raw@, interactive@) && old(gate).admits(TrafficLane::Interactive),
        (out == Some(TrafficLane::Bulk)) <==> spells(raw@, bulk@) && old(gate).admits(TrafficLane::Bulk),
        (out == Some(TrafficLane::Background)) <==> spells(raw@, background@) && old(gate).admits(TrafficLane::Background),
{
    let named = parse_label(raw, interactive, bulk, background);
    assert((named == Some(TrafficLane::Interactive)) <==> spells(raw@, interactive@));
    assert((named == Some(TrafficLane::Bulk)) <==> spells(raw@, bulk@));
    assert((named == Some(TrafficLane::Background)) <==> spells(raw@, background@));
    assert((named is None) <==> !spells(raw@, interactive@) && !spells(raw@, bulk@) && !spells(raw@, background@));
    let Some(lane) = named else { return None; };
    if gate.take(lane).is_ok() { Some(lane) } else { None }
}

/// For counts that are not negative, the flushed part leaves the range only where the whole count does. So a refused
/// table is one whose rows do not fit, whichever part was added first.
proof fn a_partial_count_overflows_only_with_the_whole(total: i64, flushed: Option<i64>, live: i64)
    requires
        0 <= total, 0 <= stored(flushed), 0 <= live,
        fits(total + stored(flushed) + live),
    ensures fits(total + stored(flushed)), fits(total + live),
{
}

/// Two integers stand by their values, as the walk of two integer keys places them without a height.
proof fn integers_stand_by_value(left: i128, right: i128)
    ensures heights(height(Number::Integer(left)), height(Number::Integer(right))) == int_order(left as int, right as int),
{
    broadcast use vstd::arithmetic::mul::group_mul_basics;
}

/// The order of any two numbers, seen from the other side, is the reverse.
proof fn the_order_of_numbers_reverses(left: Number<'_, '_>, right: Number<'_, '_>)
    ensures heights(height(right), height(left)) == reverse_order(heights(height(left), height(right))),
{
}

}
