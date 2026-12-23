// What a reader may rely on when its page is read under a named hold.
use crate::delivery::expired;
use crate::feed_hold_step::{held, Held};
use vstd::prelude::*;

verus! {

/// A page is never answered below what the hold keeps, nor below what the database retains.
pub fn no_page_below_the_hold(after: u64, floor: u64, from: u64, same: bool)
    requires after < from || after < floor,
{
    let out = held(after, floor, Some(from), same);
    assert(!(out is Live));
}

/// Once the enrollment that the reader began with is gone, no page is answered, whatever stands under its name.
pub fn a_replaced_hold_ends_the_reader(after: u64, floor: u64, from: Option<u64>) {
    let out = held(after, floor, from, false);
    assert(!(out is Live));
}

/// A reader that starts again at the floor it was told is not told the same floor again.
pub fn the_told_floor_is_far_enough(after: u64, floor: u64, from: Option<u64>, same: bool) {
    if let Held::Before { floor: told } = held(after, floor, from, same) {
        assert(after < told);
        if let Held::Before { floor: again } = held(told, floor, from, same) {
            assert(told < again);
        }
    }
}

/// The retained floor ends a reader with a hold at the same cursors as a reader without one.
pub fn a_hold_does_not_reach_past_the_floor(after: u64, floor: u64, from: Option<u64>, same: bool) {
    let gone = expired(after, floor, 0, 0, false);
    let out = held(after, floor, from, same);
    assert(gone ==> out == (Held::Before { floor }));
}

}
