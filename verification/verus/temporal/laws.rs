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

}
