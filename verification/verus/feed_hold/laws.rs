// What a reader may rely on when its page is read under a named hold.
use crate::change_step::{starts_after, starts_empty};
use crate::delivery::{expired, expired_by_version};
use crate::feed_hold_step::{held, hold_judged_at, stands, within, Held};
use vstd::prelude::*;

verus! {

/// At the start of a standing hold, the hold and the change page enforce the same retained floor.
pub fn a_hold_starting_at_the_floor_agrees_with_change_page(cursor: Option<u64>, floor: u64) {
    let after = starts_after(cursor, floor);
    let gone = expired_by_version(after, floor);
    let out = held(after, floor, Some(floor), true);
    assert(gone == (cursor matches Some(at) && at < floor));
    assert(out is Live == !gone);
    assert(gone ==> out == (Held::Before { floor }));
}

/// Starting fresh and resuming at a positive floor scan the same suffix but differ on prior images.
pub fn a_fresh_scan_keeps_no_prior_images(floor: u64)
    requires floor > 0,
{
    let fresh = starts_after(None, floor);
    let resumed = starts_after(Some(floor), floor);
    let empty = starts_empty(None);
    let resumed_empty = starts_empty(Some(floor));
    assert(fresh == floor && resumed == fresh);
    assert(empty && !resumed_empty);
}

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

/// A hold never ends before its expiry has truly passed, and an erase waits past it for no longer than the witness is wide.
pub fn a_hold_ends_late_and_not_by_much(earliest: i64, latest: i64, Ghost(now): Ghost<int>, Ghost(expires): Ghost<int>)
    requires earliest <= latest, within(now, earliest, latest),
{
    let seen = hold_judged_at(earliest, latest);
    assert(!stands(expires, seen as int) ==> expires <= now);
    assert(stands(expires, seen as int) ==> now < expires + (latest - earliest));
}

}
