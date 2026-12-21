#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    pub open spec fn counter_sum_is_bounded(current: i64, delta: i64, minimum: i64, maximum: i64) -> bool {
        let sum = current as int + delta as int;
        minimum as int <= sum && sum <= maximum as int
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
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

/// A live, unchanged, unbound counter still records its result but needs no carrier put.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (before != next || carrier_changed || bound),
))]
pub(super) fn counter_put(before: i64, next: i64, carrier_changed: bool, bound: bool) -> bool {
    before != next || carrier_changed || bound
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
