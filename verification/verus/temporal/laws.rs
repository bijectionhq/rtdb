use crate::{Timestamp, basis, ceiling, events, ordering};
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

fn one_split(split: i64, left: i64, right: i64) -> (out: (Vec<Timestamp>, Vec<Timestamp>))
    requires i64::MIN < split < i64::MAX,
    ensures
        out.0@ == seq![Timestamp(i64::MIN), Timestamp(split), Timestamp(i64::MAX)],
        out.1@ == seq![Timestamp(left), Timestamp(right)],
        ceiling::valid_ceiling(out.0@, out.1@),
{
    let valid = vec![Timestamp(i64::MIN), Timestamp(split), Timestamp(i64::MAX)];
    let system = vec![Timestamp(left), Timestamp(right)];
    proof {
        assert forall|i: int, j: int| 0 <= i < j < valid@.len()
            implies #[trigger] valid@[i].0 < #[trigger] valid@[j].0 by {
            assert(valid@[0] == Timestamp(i64::MIN));
            assert(valid@[1] == Timestamp(split));
            assert(valid@[2] == Timestamp(i64::MAX));
        }
    }
    (valid, system)
}

pub fn one_split_projects_the_ordered_overlaps(
    split: i64, lower: i64, upper: i64, left: i64, right: i64,
)
    requires i64::MIN < split < i64::MAX, lower < upper,
{
    let (valid, system) = one_split(split, left, right);
    let query = (Timestamp(lower), Timestamp(upper));
    let (first, last) = ceiling::cell_window(valid.as_slice(), system.as_slice(), query.0, query.1);
    assert((first as int <= 0 <= last as int) == ceiling::meets(valid@, 0, query.0, query.1));
    assert((first as int <= 1 <= last as int) == ceiling::meets(valid@, 1, query.0, query.1));
    assert((first == 0) == (lower < split));
    assert((last == 1) == (split < upper));
    if first == 0 {
        let clipped = ceiling::clip_cell((valid[0], valid[1]), query);
        assert(clipped == (Timestamp(lower), Timestamp(if upper < split { upper } else { split })));
        assert(system[0] == Timestamp(left));
    }
    if last == 1 {
        let clipped = ceiling::clip_cell((valid[1], valid[2]), query);
        assert(clipped == (Timestamp(if lower < split { split } else { lower }), Timestamp(upper)));
        assert(system[1] == Timestamp(right));
    }
}

pub fn one_split_projects_an_empty_cell_at_every_position(
    split: i64, point: i64, left: i64, right: i64,
)
    requires i64::MIN < split < i64::MAX,
{
    let (valid, system) = one_split(split, left, right);
    let at = Timestamp(point);
    let (first, last) = ceiling::cell_window(valid.as_slice(), system.as_slice(), at, at);
    assert(first == last);
    assert(first == if point < split { 0usize } else { 1usize });
    assert(valid@[first as int].0 <= point <= valid@[first as int + 1].0);
    let clipped = ceiling::clip_cell((valid[first], valid[first + 1]), (at, at));
    assert(clipped == (at, at));
    assert(system@[first as int] == Timestamp(if point < split { left } else { right }));
}

}
