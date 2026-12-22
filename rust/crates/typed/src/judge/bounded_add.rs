#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: sql_resolution_candidate = RTDB.Core.Resolve.BoundedAdd.apply
    pub open spec fn counter_sum_is_bounded(current: i64, delta: i64, minimum: i64, maximum: i64) -> bool {
        let sum = current as int + delta as int;
        minimum as int <= sum && sum <= maximum as int
    }

    /// The part of `requested` a clamping add applies: all of it while the counter stays within its bound on the side
    /// it moves toward, else exactly what reaches that bound, and nothing from a counter already at or past it.
    pub open spec fn clamped_delta(current: i64, requested: i64, minimum: i64, maximum: i64) -> int {
        if requested > 0 {
            let room = maximum as int - current as int;
            if room <= 0 { 0 } else if requested as int <= room { requested as int } else { room }
        } else {
            let room = minimum as int - current as int;
            if room >= 0 { 0 } else if requested as int >= room { requested as int } else { room }
        }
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

/// A clamping add's next value and applied delta ([`clamped_delta`]). The next value is computed here, where its range
/// is proved, so the caller adds nothing itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.1 as int == clamped_delta(current, requested, minimum, maximum),
    out.0 as int == current as int + out.1 as int,
))]
pub(super) fn clamped(current: i64, requested: i64, minimum: i64, maximum: i64) -> (i64, i64) {
    let delta = if requested > 0 {
        let room = maximum as i128 - current as i128;
        if room <= 0 { 0 } else if (requested as i128) <= room { requested } else { room as i64 }
    } else {
        let room = minimum as i128 - current as i128;
        if room >= 0 { 0 } else if (requested as i128) >= room { requested } else { room as i64 }
    };
    (current + delta, delta)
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

#[test]
fn a_clamping_add_stops_at_the_bound_it_moves_toward() {
    for (current, requested, min, max, expected) in [
        (5, 3, 0, 10, (8, 3)),
        (5, 9, 0, 10, (10, 5)),
        (5, -9, 0, 10, (0, -5)),
        (12, 4, 0, 10, (12, 0)),
        (-3, -4, 0, 10, (-3, 0)),
        (0, i64::MAX, i64::MIN, i64::MAX, (i64::MAX, i64::MAX)),
        (i64::MAX, i64::MIN, i64::MIN, i64::MAX, (-1, i64::MIN)),
        (0, 0, 0, 0, (0, 0)),
    ] {
        assert_eq!(clamped(current, requested, min, max), expected);
    }
}
