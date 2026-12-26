//! Admission, deadlines and fallback readings for witnessed time.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn ordered(lo: i64, hi: i64) -> bool { lo <= hi }

pub open spec fn challenged(bytes: Seq<u8>) -> bool {
    exists|i: int| 0 <= i < bytes.len() && (#[trigger] bytes[i]) != 0
}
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
    ensures out <==> (signed == requested),
))]
pub(super) fn same_segment(signed: u128, requested: u128) -> bool {
    signed == requested
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (challenged(bytes@)),
))]
pub(super) fn has_challenge(bytes: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= bytes@.len(),
            forall|j: int| 0 <= j < i ==> (#[trigger] bytes@[j]) == 0,
        decreases bytes@.len() - i,
    ))]
    while i < bytes.len() {
        if bytes[i] != 0 { return true; }
        i += 1;
    }
    false
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct >= quorum),
))]
pub(super) fn quorum_met(distinct: usize, quorum: usize) -> bool {
    distinct >= quorum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (distinct == answers),
))]
pub(super) fn all_distinct(distinct: usize, answers: usize) -> bool {
    distinct == answers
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
