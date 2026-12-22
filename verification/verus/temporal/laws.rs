use crate::ceiling::{cell_window, covers, meets, normal, overwrite_normalized, valid_ceiling};
use crate::events::{applies, position_visible, recency_step};
use crate::{Timestamp, basis, ceiling, events, ordering};
use vstd::prelude::*;

verus! {

pub fn later_erasure_applies_only_through_the_admission_head() {
    let visible = events::admit(21, true, 20, 21, 11, false);
    let invisible = events::admit(21, true, 20, 20, 11, false);
    assert(visible is Apply);
    assert(invisible is Skip);
}

pub fn already_erased_history_skips_later_coordinates_of_the_fold() {
    let write = events::admit(19, false, 20, 21, 30, true);
    let erase = events::admit(21, true, 20, 21, 30, true);
    assert(write is Skip);
    assert(erase is Skip);
}

pub fn genesis_admits_only_erases_at_or_before_its_seen_head() {
    let erase = events::admit_genesis(21, true, Some(21));
    let future = events::admit_genesis(21, true, Some(20));
    let unseen = events::admit_genesis(21, true, None);
    let ordinary = events::admit_genesis(20, false, Some(21));
    assert(erase is Apply);
    assert(future is Skip);
    assert(unseen is Skip);
    assert(ordinary is Skip);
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

/// Two copies of a table that differ only in versions which ended at or below the floor show a query the same ones: such
/// a version overlaps no window that a query reads, and every other version overlaps it as it did the window asked for.
pub fn a_stored_version_that_ended_below_the_floor_is_never_read(
    floor: i64, lo: i64, hi: i64, began: i64, ended: i64,
)
    requires lo < hi, began < ended,
{
    if let Some(window) = basis::from_floor(floor, lo, hi) {
        proof {
            if began < window.1 && window.0 < ended {
                let at = if began >= window.0 { began } else { window.0 };
                assert(basis::holds(window, at));
            }
            if ended > floor && began < hi && lo < ended {
                let lo_floor = if lo >= floor { lo } else { floor };
                let at = if began >= lo_floor { began } else { lo_floor };
                assert(basis::holds((lo, hi), at) && floor <= at);
                assert(basis::holds(window, at));
            }
        }
        assert(ended <= floor ==> !(began < window.1 && window.0 < ended));
        assert(ended > floor ==> ((began < window.1 && window.0 < ended) <==> (began < hi && lo < ended)));
    }
}

pub fn a_slow_clock_still_reaches_the_cut() {
    let time = basis::query_clock(19, 20);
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

// LAW RTDB-TIME-08.
#[verus_spec(
    requires valid_ceiling(old(bounds)@, old(ceilings)@), normal(old(bounds)@, old(ceilings)@),
        lower.0 <= upper.0,
    ensures forall|point: i64, cell: int|
        lower.0 <= point < upper.0 && #[trigger] covers(final(bounds)@, cell, point)
        ==> final(ceilings)@[cell] == system_from,
)]
fn applying_a_write_sets_the_ceiling_at_every_covered_point(
    bounds: &mut Vec<Timestamp>,
    ceilings: &mut Vec<Timestamp>,
    lower: Timestamp,
    upper: Timestamp,
    system_from: Timestamp,
) {
    overwrite_normalized(bounds, ceilings, lower, upper, system_from);
}

// LAW RTDB-TIME-09.
#[verus_spec(out =>
    requires valid_ceiling(bounds@, ceilings@), lower.0 < upper.0,
    ensures forall|point: i64, cell: int|
        lower.0 <= point < upper.0 && #[trigger] covers(bounds@, cell, point)
        ==> out.0 <= cell <= out.1,
)]
fn clipping_never_skips_a_queried_point(
    bounds: &[Timestamp],
    ceilings: &[Timestamp],
    lower: Timestamp,
    upper: Timestamp,
) -> (usize, usize) {
    let out = cell_window(bounds, ceilings, lower, upper);
    proof! {
        assert forall|point: i64, cell: int|
            lower.0 <= point < upper.0 && #[trigger] covers(bounds@, cell, point)
            implies out.0 <= cell <= out.1 by {
            assert(meets(bounds@, cell, lower, upper));
        }
    }
    out
}

// LAW RTDB-TIME-01.
#[verus_spec(out =>
    ensures out,
)]
fn an_erase_in_the_admitted_history_applies_beyond_the_query_time(
    erase_time: i64,
    query_upper: i64,
) -> bool {
    applies(false, true, erase_time, Some(query_upper))
}

// LAW RTDB-TIME-02.
#[verus_spec(out =>
    requires query_upper <= system_from,
    ensures !out,
)]
fn an_ordinary_future_event_is_excluded(system_from: i64, query_upper: i64) -> bool {
    applies(false, false, system_from, Some(query_upper))
}

// LAW RTDB-TIME-03.
#[verus_spec(out =>
    ensures !out,
)]
fn no_older_event_survives_a_preceding_erase(erase: bool, time: i64, upper: Option<i64>) -> bool {
    applies(true, erase, time, upper)
}

// LAW RTDB-TIME-04.
#[verus_spec(out =>
    requires earlier_end <= start,
    ensures out.1 ==> earlier_end <= out.0,
)]
fn an_early_recency_stop_bounds_all_preceding_valid_intervals(
    previous: i64,
    start: i64,
    end: i64,
    system_end: i64,
    earlier_end: i64,
) -> (i64, bool) {
    recency_step(previous, start, end, system_end)
}

// LAW RTDB-TIME-05.
#[verus_spec(out =>
    requires valid_point < end, system_point < system_end,
    ensures valid_point < out.0 || system_point < out.0,
)]
fn recency_cannot_prune_a_live_point(
    previous: i64,
    start: i64,
    end: i64,
    system_end: i64,
    valid_point: i64,
    system_point: i64,
) -> (i64, bool) {
    recency_step(previous, start, end, system_end)
}

#[verus_spec(out =>
    requires selected < later,
    ensures out == (Some(true), Some(false), Some(true)),
)]
fn exact_cut_excludes_a_later_position_and_applies_erasure(
    selected: i64,
    later: i64,
) -> (Option<bool>, Option<bool>, Option<bool>) {
    (
        position_visible(Some(selected), selected, false),
        position_visible(Some(later), selected, false),
        position_visible(Some(later), selected, true),
    )
}
