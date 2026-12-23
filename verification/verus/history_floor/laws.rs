use crate::floor::{pin_stays, raises, within, RaisedFloor};
use crate::timestamp::Timestamp;
use vstd::prelude::*;

verus! {

/// Raises compose: whatever a head folded in between, its floor lies above every floor it held before.
pub proof fn raises_compose(first: RaisedFloor, second: RaisedFloor, third: RaisedFloor)
    requires raises(Some(first), second), raises(Some(second), third),
    ensures raises(Some(first), third), !raises(Some(third), first),
{}

/// A second restore to a lower cap ends every pin that one restore to it would.
pub proof fn a_lower_cap_ends_no_less(after: Option<u64>, time: Timestamp, position: u64, cap: Timestamp, lower: u64, before: Timestamp)
    requires lower <= position, before.0 <= cap.0, within(after, time, lower, before),
    ensures within(after, time, position, cap),
{}

/// A pin at the cap of a restore stays.
pub fn a_pin_at_the_cap_stays(position: u64, cap: Timestamp) -> (out: bool)
    ensures out,
{
    pin_stays(Some(position), cap, position, cap) && pin_stays(None, cap, position, cap)
}

}
