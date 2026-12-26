use crate::{Timestamp, basis, ceiling, events, ordering, representation, valid_coverage};
use vstd::prelude::*;

verus! {

// lean-link: temporal = RTDB.Core.Temporal.EventAdmission.admitEvent
pub open spec fn admits_event(time: int, erase: bool, cut: int, seen: int, cap: int, masked: bool) -> bool {
    time <= seen && !masked && (erase || (time <= cut && time < cap))
}

// lean-link: temporal = RTDB.Core.Temporal.EventAdmission.admitEvent
pub open spec fn admission(time: int, erase: bool, cut: int, seen: int, cap: int, masked: bool) -> int {
    if time > seen || masked { 0 }
    else if erase { 1 }
    else if time > cut || time >= cap { 0 }
    else { 1 }
}

// lean-link: temporal = RTDB.Core.Temporal.query_clock
pub open spec fn query_clock(observed: int, cut: int) -> int {
    if cut <= observed { observed } else { cut }
}

// lean-link: temporal = RTDB.Repr.Recency.extendBound
pub open spec fn recency_bound_step(previous: int, valid_from: int, valid_to: int, system_to: int) -> (int, bool) {
    let last = if valid_to < system_to { valid_to } else { system_to };
    let best = if previous > last { previous } else { last };
    (best, best >= valid_from)
}

// lean-link: temporal = RTDB.Core.Coord.Lt
pub open spec fn step(time: int, ordinal: nat, previous: int, previous_ordinal: nat) -> bool {
    time < previous || (time == previous && ordinal < previous_ordinal)
}

// lean-link: temporal = RTDB.Core.Temporal.systemWindowCap
pub open spec fn window(cut: int, lo: int, hi: int) -> int {
    if lo < hi && cut < lo { cut + 1 }
    else if cut + 1 < hi { cut + 1 } else { hi }
}

// lean-link: temporal = RTDB.Core.Temporal.capSystem
pub open spec fn window_start(cut: int, lo: int, hi: int) -> int {
    let upper = window(cut, lo, hi);
    if lo < hi && cut < lo { cut }
    else if lo < upper { lo } else { upper }
}

// lean-link: temporal = RTDB.Core.Temporal.EventAdmission.admitGenesis
pub open spec fn genesis_admits(time: int, erase: bool, observed: bool, head: int) -> bool {
    erase && observed && time <= head
}

pub fn genesis_projects_to_the_link(time: i64, erase: bool, head: i64, cap: i64, masked: bool) {
    let present = events::admit_at(events::Horizon::Genesis { seen: Some(head) }, cap, time, erase, masked);
    let absent = events::admit_at(events::Horizon::Genesis { seen: None }, cap, time, erase, masked);
    assert((present is Apply) == genesis_admits(time as int, erase, true, head as int));
    assert((absent is Apply) == genesis_admits(time as int, erase, false, head as int));
}

pub fn admission_projects_to_the_link(
    time: i64, erase: bool, cut: i64, seen: i64, cap: i64, masked: bool,
) {
    let outcome = events::admit_at(events::Horizon::Applied { cut, seen }, cap, time, erase, masked);
    assert((outcome is Apply) == admits_event(time as int, erase, cut as int, seen as int, cap as int, masked));
    proof {
        let code: int = if outcome is Apply { 1 } else { 0 };
        assert(code == admission(time as int, erase, cut as int, seen as int, cap as int, masked));
    }
}

pub fn query_clock_projects_to_the_link(observed: i64, cut: i64) {
    let clock = basis::query_clock(observed, cut);
    assert(clock as int == query_clock(observed as int, cut as int));
}

pub fn recency_bound_step_projects_to_the_link(previous: i64, valid_from: i64, valid_to: i64, system_to: i64) {
    let (bound, stop) = events::recency_step(previous, valid_from, valid_to, system_to);
    assert((bound as int, stop) == recency_bound_step(previous as int, valid_from as int, valid_to as int, system_to as int));
}

pub fn coordinate_step_projects_to_the_link(
    time: i64, ordinal: u64, previous: i64, previous_ordinal: u64,
) {
    let advances = ordering::precedes(time, ordinal, previous, previous_ordinal);
    assert(advances == step(time as int, ordinal as nat, previous as int, previous_ordinal as nat));
}

pub fn window_cap_projects_to_the_link(cut: i64, cutoff: i64, lo: i64, hi: i64)
    requires cut as int + 1 == cutoff as int, lo <= hi,
{
    let observed = basis::cap_system(cut, cutoff, lo, hi);
    assert(observed.1 as int == window(cut as int, lo as int, hi as int));
    assert(observed.0 as int == window_start(cut as int, lo as int, hi as int));
}

// lean-link: temporal = RTDB.Repr.Temporal.clipUncovered
pub open spec fn point_cell_clip(
    point: int, cell_lo: int, cell_hi: int, span_lo: int, span_hi: int,
) -> (int, int) {
    if span_hi <= point {
        (if span_hi < cell_lo { cell_lo } else { span_hi }, cell_hi)
    } else {
        (cell_lo, if cell_hi < span_lo { cell_hi } else { span_lo })
    }
}

// lean-link: temporal = RTDB.Repr.Temporal.joinConnected
pub open spec fn join_coverage(left_lo: int, left_hi: int, right_lo: int, right_hi: int) -> (int, int) {
    (if left_lo < right_lo { left_lo } else { right_lo },
     if left_hi > right_hi { left_hi } else { right_hi })
}

pub fn point_cell_clip_projects_to_the_link(
    point: i64, cell_lo: i64, cell_hi: i64, span_lo: i64, span_hi: i64,
)
    requires cell_lo <= point < cell_hi, span_lo < span_hi, !(span_lo <= point < span_hi),
{
    let (lo, hi) = representation::retain_uncovered((cell_lo, cell_hi), (span_lo, span_hi), point);
    assert((lo as int, hi as int) == point_cell_clip(point as int, cell_lo as int, cell_hi as int,
        span_lo as int, span_hi as int));
}

pub fn joined_coverage_projects_to_the_link(left_lo: i64, left_hi: i64, right_lo: i64, right_hi: i64)
    requires left_lo <= left_hi, right_lo <= right_hi, left_lo <= right_hi, right_lo <= left_hi,
{
    let (lo, hi) = valid_coverage::join_connected((left_lo, left_hi), (right_lo, right_hi));
    assert((lo as int, hi as int) == join_coverage(left_lo as int, left_hi as int,
        right_lo as int, right_hi as int));
}

// lean-link: temporal = RTDB.Core.Temporal.overwrite
pub open spec fn overwrite_at(point: int, lower: int, upper: int, previous: int, assigned: int) -> int {
    if lower <= point && point < upper { assigned } else { previous }
}

pub fn normalized_overwrite_projects_to_the_link(
    bounds: &mut Vec<Timestamp>, ceilings: &mut Vec<Timestamp>,
    lower: Timestamp, upper: Timestamp, assigned: Timestamp,
)
    requires
        ceiling::valid_ceiling(old(bounds)@, old(ceilings)@),
        ceiling::normal(old(bounds)@, old(ceilings)@),
        lower.0 <= upper.0,
    ensures
        forall|p: i64, old_cell: int, new_cell: int|
            #[trigger] ceiling::covers(old(bounds)@, old_cell, p)
                && #[trigger] ceiling::covers(final(bounds)@, new_cell, p)
            ==> final(ceilings)@[new_cell].0 as int == overwrite_at(
                p as int, lower.0 as int, upper.0 as int,
                old(ceilings)@[old_cell].0 as int, assigned.0 as int,
            ),
{
    ceiling::overwrite_normalized(bounds, ceilings, lower, upper, assigned);
}

}
