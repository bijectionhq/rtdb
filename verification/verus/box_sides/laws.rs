use crate::box_sides::{a_turn_passes, clip, keeps};
use crate::boxes::HALF_TURN;
use crate::float::{ieee, ordered_are_numbers};
use crate::places::{in_a_part, in_the_turn, spans};
use vstd::prelude::*;

verus! {

/// An edge along a meridian that the box has, its sides included, is in the box, as each position of it is.
fn an_edge_on_a_side_is_in_the_box(west: f64, east: f64, x: f64)
    requires ieee(), a_turn_passes(west, east), in_the_turn(x), spans(west, east, x),
{
    proof {
        ordered_are_numbers(x, HALF_TURN);
    }
    let parts = clip(west, east, x, x);
    proof {
        assert(x.ieee_le(x));
        assert(in_a_part(parts@, x));
    }
    assert(parts@.len() > 0);
    let kept = keeps(west, east, x, x);
    assert(kept);
}

}
