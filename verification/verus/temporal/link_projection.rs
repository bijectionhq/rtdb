use crate::{basis, events, ordering};
use vstd::prelude::*;

verus! {

pub open spec fn admit(time: int, erase: bool, cut: int, seen: int) -> bool {
    erase && cut < time && time <= seen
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
