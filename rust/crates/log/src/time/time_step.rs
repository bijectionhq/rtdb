//! Admission, deadlines and fallback readings for witnessed time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered(lo: i64, hi: i64) -> bool { lo <= hi }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ordered(lower, upper)),
))]
pub(super) fn interval_ordered(lower: i64, upper: i64) -> bool {
    lower <= upper
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (valid && covered),
))]
pub(super) fn policy_admitted(valid: bool, covered: bool) -> bool {
    valid && covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (at > upper + limit),
))]
pub(super) fn past_limit(at: i64, upper: i64, limit: u64) -> bool {
    at as i128 > upper as i128 + limit as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 1_000 <= micros < (out + 1) * 1_000,
))]
pub(super) const fn pacing_millis(micros: i64) -> i64 {
    if micros >= 0 {
        (micros as u64 / 1_000) as i64
    } else {
        // Floor division, including at the most negative timestamp.
        -1 - ((-(micros + 1)) as u64 / 1_000) as i64
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match observed { Some(reached) => reached, None => true },
))]
pub(super) fn wall_in_reach(observed: Option<bool>) -> bool {
    match observed {
        Some(reached) => reached,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match checked { Some(at) => at, None => wall },
))]
pub(super) fn vouched_wall(wall: i64, checked: Option<i64>) -> i64 {
    match checked {
        Some(at) => at,
        None => wall,
    }
}

/// A prepared round can advance only the clock and opening that collected it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (same_epoch && same_clock && same_opening && same_log && current && !withdrawn),
))]
pub(super) fn may_consume(
    same_epoch: bool, same_clock: bool, same_opening: bool, same_log: bool, current: bool, withdrawn: bool,
) -> bool {
    same_epoch && same_clock && same_opening && same_log && current && !withdrawn
}
