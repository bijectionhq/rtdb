use crate::floor::{floor_position, origin_fits, pin_origin, raises, RaisedFloor};
use crate::restored_claims::{pin_stays, within};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// Raises compose: whatever a head folded in between, its floor lies above every floor it held before.
pub proof fn raises_compose(first: RaisedFloor, second: RaisedFloor, third: RaisedFloor)
    requires raises(Some(first), second), raises(Some(second), third),
    ensures raises(Some(first), third), !raises(Some(third), first),
{}

/// A raise moves the first kept version up, also the first raise unless it lies at zero.
pub fn a_raise_keeps_no_more(held: Option<RaisedFloor>, next: RaisedFloor) -> (out: (u64, u64))
    requires raises(held, next),
    ensures out.0 <= out.1, held is Some ==> out.0 < out.1,
{
    (floor_position(held), floor_position(Some(next)))
}

/// A second restore to a lower cap ends every pin that one restore to it would.
pub proof fn a_lower_cap_ends_no_less(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp, lower: u64, before: Timestamp)
    requires lower <= position, before.0 <= cap.0, within(after, time, lower, before),
    ensures within(after, time, position, cap),
{}

/// Renewed any number of times, a cursor's pin holds from its first record on: each renewal names the position before it.
pub fn a_renewed_cursor_keeps_its_origin(first: u64, second: u64, third: u64, after: Option<u64>) -> (out: bool)
    requires first < second, second < third,
    ensures out,
{
    assert(origin_fits(second, Some(first), after, true));
    match pin_origin(second, Some(first), after, true) {
        Ok(held) => match pin_origin(third, Some(held), after, true) {
            Ok(held) => held == first,
            Err(_) => false,
        },
        Err(_) => false,
    }
}

/// A pin at the cap of a restore stays.
pub fn a_pin_at_the_cap_stays(position: u64, cap: Timestamp) -> (out: bool)
    ensures out,
{
    pin_stays(Some(position), cap, position, cap) && pin_stays(None, cap, position, cap)
}

}
