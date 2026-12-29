use vstd::prelude::*;

use crate::visit_step::{next_visit, park_at, Owed, Pauses, SeatUse};

verus! {

/// A request that runs keeps its seat, for however long.
pub(crate) fn a_seat_in_use_is_never_due_to_park(erase_only: bool, idle_for: i64) {
    let due = park_at(SeatUse::Busy, erase_only, idle_for);
    assert(due is None);
}

/// An unread head brings a visit within the longest pause, whatever else is owed.
pub(crate) fn a_head_is_read_within_the_longest_pause(owed: Owed, pauses: Pauses)
    requires
        0 <= pauses.least <= pauses.unread,
        owed.standing_read <= 0,
        owed.standing_due <= pauses.unread,
{
    let next = next_visit(owed, pauses);
    assert(next <= pauses.unread);
}

/// A seat that is not due to park is never visited without a pause.
pub(crate) fn a_seat_that_does_not_park_does_not_spin(owed: Owed, pauses: Pauses)
    requires 0 < pauses.least, owed.park is None,
{
    let next = next_visit(owed, pauses);
    assert(next >= pauses.least);
}

}
