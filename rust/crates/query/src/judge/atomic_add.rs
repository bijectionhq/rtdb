#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: sql_resolution_candidate = RTDB.Core.Resolve.AtomicAdd.apply
    pub open spec fn counter_sum_is_bounded(current: i64, delta: i64, minimum: i64, maximum: i64) -> bool {
        let sum = current as int + delta as int;
        minimum as int <= sum && sum <= maximum as int
    }

    pub open spec fn an_add_reaches(delta: i64, next: i64, minimum: i64, maximum: i64) -> bool {
        exists|current: i64| #[trigger] counter_sum_is_bounded(current, delta, minimum, maximum)
            && current as int + delta as int == next as int
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    current == 0 ==> out == (if minimum <= delta && delta <= maximum { Some(delta) } else { None }),
    match out {
        Some(next) => counter_sum_is_bounded(current, delta, minimum, maximum)
            && next as int == current as int + delta as int,
        None => !counter_sum_is_bounded(current, delta, minimum, maximum),
    },
))]
pub(super) fn checked(current: i64, delta: i64, minimum: i64, maximum: i64) -> Option<i64> {
    match current.checked_add(delta) {
        Some(next) if minimum <= next && next <= maximum => Some(next),
        _ => None,
    }
}
/// Whether an add of `delta` that stays within its bounds can have left the counter at `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == an_add_reaches(delta, next, minimum, maximum),
    next == delta ==> (out <==> (minimum <= delta && delta <= maximum)),
))]
pub fn may_reach(delta: i64, next: i64, minimum: i64, maximum: i64) -> bool {
    let before = next as i128 - delta as i128;
    let reached = next >= minimum && next <= maximum && i64::MIN as i128 <= before && before <= i64::MAX as i128;
    #[cfg(verus_keep_ghost)]
    proof! {
        if reached {
            assert(counter_sum_is_bounded(before as i64, delta, minimum, maximum));
        }
    }
    reached
}

#[test]
fn hot_delta_checks_each_partial_sum_including_machine_limits() {
    for (before, delta, min, max, expected) in [
        (0, i64::MIN, i64::MIN, i64::MIN, Some(i64::MIN)),
        (0, i64::MAX, i64::MAX, i64::MAX, Some(i64::MAX)),
        (i64::MAX, 1, i64::MIN, i64::MAX, None),
        (i64::MIN, -1, i64::MIN, i64::MAX, None),
        (1, -1, 0, 0, Some(0)),
        (0, -1, 0, i64::MAX, None),
        (1, 1, 0, 1, None),
        (1, 0, 2, 1, None),
    ] {
        assert_eq!(checked(before, delta, min, max), expected);
    }
}
