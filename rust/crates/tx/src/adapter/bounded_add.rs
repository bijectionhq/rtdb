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
