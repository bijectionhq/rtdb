use crate::{basis, events, ordering};
use vstd::prelude::*;

verus! {

pub open spec fn admit(time: int, erase: bool, cut: int, seen: int) -> bool {
    erase && cut < time && time <= seen
}

pub open spec fn admission(time: int, erase: bool, cut: int, seen: int, cap: int, masked: bool) -> int {
    if time > seen { 0 }
    else if time > cut && erase { 2 }
    else if time > cut || masked || (!erase && time >= cap) { 0 }
    else { 1 }
}

pub open spec fn query_clock(observed: int, explicit: int, has_explicit: bool, cut: int) -> int {
    let candidate = if has_explicit { explicit } else { observed };
    if cut <= candidate { candidate } else { cut }
}

pub open spec fn recency_bound_step(previous: int, valid_from: int, valid_to: int, system_to: int) -> (int, bool) {
    let last = if valid_to < system_to { valid_to } else { system_to };
    let best = if previous > last { previous } else { last };
    (best, best >= valid_from)
}

pub open spec fn step(time: int, ordinal: nat, previous: int, previous_ordinal: nat) -> bool {
    time < previous || (time == previous && ordinal < previous_ordinal)
}

pub open spec fn window(cut: int, lo: int, hi: int) -> int {
    if lo < hi && cut < lo { cut + 1 }
    else if cut + 1 < hi { cut + 1 } else { hi }
}

pub fn admission_refusal_projects_to_the_link(
    time: i64, erase: bool, cut: i64, seen: i64, cap: i64, masked: bool,
) {
    let outcome = events::admit(time, erase, cut, seen, cap, masked);
    assert((outcome is Refuse) == admit(time as int, erase, cut as int, seen as int));
    proof {
        let code: int = if outcome is Refuse { 2 } else if outcome is Apply { 1 } else { 0 };
        assert(code == admission(time as int, erase, cut as int, seen as int, cap as int, masked));
    }
}

pub fn query_clock_projects_to_the_link(observed: i64, explicit: i64, has_explicit: bool, cut: i64) {
    let clock = basis::query_clock(observed, if has_explicit { Some(explicit) } else { None }, cut);
    assert(clock as int == query_clock(observed as int, explicit as int, has_explicit, cut as int));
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
}

}
