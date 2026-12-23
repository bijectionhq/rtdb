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

    /// Some counter under some bounds takes `effective` of a clamping add of `requested`.
    pub open spec fn a_clamp_applies(requested: i64, effective: i64) -> bool {
        exists|current: i64, minimum: i64, maximum: i64|
            #[trigger] clamped_delta(current, requested, minimum, maximum) == effective as int
    }

    /// Some counter reaches `next` by an add of `delta` that stays within the bounds.
    pub open spec fn an_add_reaches(delta: i64, next: i64, minimum: i64, maximum: i64) -> bool {
        exists|current: i64| #[trigger] counter_sum_is_bounded(current, delta, minimum, maximum)
            && current as int + delta as int == next as int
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

/// Whether an applied add of `requested` can state `effective` as what it added. `refuses` says that the add is refused
/// where it does not fit, so an applied one added all of it. A holder of the record alone knows no counter.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    refuses ==> out == (effective == requested),
    !refuses ==> out == a_clamp_applies(requested, effective),
))]
pub fn may_apply(refuses: bool, requested: i64, effective: i64) -> bool {
    if refuses { return effective == requested; }
    let within = if requested > 0 { 0 <= effective && effective <= requested } else { requested <= effective && effective <= 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        if within && requested > 0 {
            assert(clamped_delta(0, requested, 0, effective) == effective as int);
        } else if within {
            assert(clamped_delta(0, requested, effective, 0) == effective as int);
        }
    }
    within
}

/// Whether an add of `delta` that stays within its bounds can have left the counter at `next`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == an_add_reaches(delta, next, minimum, maximum)))]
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
fn a_record_states_only_an_add_that_some_counter_takes() {
    for (refuses, requested, effective, may) in [
        (true, 5, 5, true), (true, 5, 4, false), (true, 0, 0, true),
        (false, 5, 0, true), (false, 5, 5, true), (false, 5, 6, false), (false, 5, -1, false),
        (false, -5, -5, true), (false, -5, 1, false), (false, 0, 0, true), (false, 0, 1, false),
        (false, i64::MIN, i64::MIN, true),
    ] {
        assert_eq!(may_apply(refuses, requested, effective), may, "{refuses} {requested} {effective}");
    }
    for (delta, next, min, max, may) in [
        (3, 5, 0, 10, true), (3, 11, 0, 10, false), (3, -1, 0, 10, false), (0, 5, 5, 5, true),
        (i64::MAX, i64::MIN, i64::MIN, i64::MAX, false), (i64::MIN, i64::MIN, i64::MIN, 0, true),
        (-1, i64::MAX, i64::MIN, i64::MAX, false),
    ] {
        assert_eq!(may_reach(delta, next, min, max), may, "{delta} {next}");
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
