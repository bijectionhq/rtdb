use crate::{basis, events, ordering};
use vstd::prelude::*;

verus! {

pub fn later_erasure_is_a_refusal_only_through_the_admission_head() {
    let visible = events::admit(21, true, 20, 21, 11, false);
    let invisible = events::admit(21, true, 20, 20, 11, false);
    assert(visible is Refuse);
    assert(invisible is Skip);
}

pub fn the_exclusive_cap_filters_writes_and_preserves_cut_erasure() {
    let write = events::admit(20, false, 20, 20, 11, false);
    let erase = events::admit(20, true, 20, 20, 11, false);
    assert(write is Skip);
    assert(erase is Apply);
}

pub fn a_repeated_coordinate_cannot_follow_itself(time: i64, ordinal: u64) {
    let admitted = ordering::precedes(time, ordinal, time, ordinal);
    assert(!admitted);
}

pub fn a_future_selector_projects_to_the_captured_chronon() {
    let window = basis::cap_system(20, 21, 40, 50);
    assert(window == (20, 21));
}

pub fn a_slow_clock_still_reaches_the_cut() {
    let time = basis::query_clock(19, Some(18), 20);
    assert(time == 20);
}

spec fn maximum(left: i64, right: i64) -> i64 {
    if left < right { right } else { left }
}

pub fn three_cell_recency_agrees_with_the_direct_maximum(
    start: i64, first: i64, second: i64, end: i64,
    left: i64, middle: i64, right: i64,
)
    requires start <= first <= second <= end,
{
    let (right_best, right_stop) = events::recency_step(i64::MIN, second, end, right);
    let best = if right_stop {
        right_best
    } else {
        let (middle_best, middle_stop) = events::recency_step(right_best, first, second, middle);
        if middle_stop { middle_best }
        else { events::recency_step(middle_best, start, first, left).0 }
    };
    let ghost left_coordinate = events::last_possible_coordinate(first, left);
    let ghost middle_coordinate = events::last_possible_coordinate(second, middle);
    let ghost right_coordinate = events::last_possible_coordinate(end, right);
    assert(best == maximum(maximum(left_coordinate, middle_coordinate), right_coordinate));
}

}
