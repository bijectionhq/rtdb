// What the opening of a window gives a decision (Lean `RTDB.Writer.Window`).
use crate::opening::{bounds_cross, opening_wait};
use vstd::prelude::*;

verus! {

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
