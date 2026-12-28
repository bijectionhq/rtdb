// What a subscriber relies on when a live total follows the clock.

use crate::{section::ValidSlice, summary_stay::*};
use vstd::prelude::*;

verus! {

/// What the total holds of a row at `clock`: the row where it counted at `time`, the row again at the clock that admits it, and
/// its inverse at the clock that removes it.
pub(crate) open spec fn folded(stay: Option<Stay>, clock: int) -> int {
    match stay {
        None => 0,
        Some(stay) => {
            (if stay.from matches Some(from) ==> from <= clock { 1int } else { 0 })
                - (if stay.until matches Some(until) && until <= clock { 1int } else { 0 })
        },
    }
}

// LAW: at every clock the total holds a row once where the row counts then, and not at all where it does not.
fn the_folded_total_is_right_at_every_clock(
    valid: ValidSlice, moving: bool, start: i64, bounds: Option<(ValidSlice, i64)>, written: i64, time: i64, clock: i64,
) {
    let window = summary_window(valid, moving);
    let stay = stay(window, start, bounds, written, time);
    proof {
        let expected = if moving { SummaryWindow::Moving(valid.from) } else { SummaryWindow::Fixed(valid) };
        if time <= clock && reached(expected, start as int, clock as int) {
            let counts = counted(expected, start as int, bounds, written, clock as int);
            assert(folded(stay, clock as int) == if counts { 1int } else { 0 });
        }
    }
}

// LAW: a row that was written at one commit and taken back at a later one leaves nothing in the total from then on, whichever
// of its ends the clock has passed between the two.
fn a_retraction_leaves_nothing(
    window: SummaryWindow, start: i64, bounds: Option<(ValidSlice, i64)>, written: i64, first: i64, second: i64, clock: i64,
) {
    let added = stay(window, start, bounds, written, first);
    let taken = stay(window, start, bounds, written, second);
    proof {
        if first <= second <= clock && reached(window, start as int, clock as int) {
            assert(folded(added, clock as int) - folded(taken, clock as int) == 0);
        }
    }
}

// LAW: every scheduled change lies after the commit that schedules it. So no change waits at a clock that was folded already.
fn nothing_is_scheduled_in_the_past(
    window: SummaryWindow, start: i64, bounds: Option<(ValidSlice, i64)>, written: i64, time: i64,
) {
    if let Some(stay) = stay(window, start, bounds, written, time) {
        assert(stay.from matches Some(from) ==> time < from);
        assert(stay.until matches Some(until) ==> time < until);
    }
}

// LAW: a kept count has no end, so the total never gives back what it admitted of one.
fn a_kept_count_never_leaves(window: SummaryWindow, start: i64, at: i64, time: i64) {
    if let Some(stay) = stay(window, start, None, at, time) {
        assert(stay.until is None);
    }
}

}
