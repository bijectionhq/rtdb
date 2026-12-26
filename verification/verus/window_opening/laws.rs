// What the opening of a window gives a decision (Lean `RTDB.Writer.Window`).
use crate::opening::{bounds_cross, opening_wait, resolution_deadline};
use vstd::prelude::*;

verus! {

/// A later local part can shorten its remaining time, never extend it.
pub fn a_later_part_cannot_restart_a_resolution(
    initial: i64, current: i64, first_bound: i64, next_bound: i64, family: Option<i64>,
)
    requires initial <= current, initial <= first_bound, current <= next_bound,
{
    let first = resolution_deadline(initial, first_bound, family, None);
    let next = resolution_deadline(current, next_bound, family, Some(first));
    assert(current <= next && next <= next_bound);
    assert(first <= current ==> next == current);
    assert(current <= first ==> next <= first);
    assert(family matches Some(deadline) ==> next <= deadline || next == current);
}

/// A decision whose witness lies below the opening waits exactly the rest: once the lower bound has grown by it, the
/// window is open.
pub fn the_wait_reaches_the_opening(opens: i64, lower: i64) {
    if let Some(delay) = opening_wait(Some(opens), lower) {
        assert(lower + delay == opens);
        let after = opening_wait(Some(opens), opens);
        assert(after is None);
    }
}

/// An open window whose bounds do not cross has an instant at the witnessed lower bound or later, before its end.
pub fn an_open_window_starts_at_or_below_the_witness(opens: i64, ends: i64, lower: i64) {
    if !bounds_cross(Some(opens), Some(ends)) && opening_wait(Some(opens), lower).is_none() {
        assert(opens < ends && opens <= lower);
    }
}

}
