//! Keeper round policy and the upper clock bound used to settle an admission.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn settled(floor: u64, generation: u64) -> bool { floor == generation }

pub open spec fn lag(micros: u64) -> int {
    if micros > i64::MAX { i64::MAX as int } else { micros as int }
}

pub open spec fn latest(wall: i64, behind: int) -> int {
    if wall + behind > i64::MAX { i64::MAX as int } else { wall + behind }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !settled(floor, generation),
))]
pub(crate) fn needs_round(floor: u64, generation: u64) -> bool {
    floor != generation
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (recorded == observed),
))]
pub(crate) fn same_edit(recorded: u64, observed: u64) -> bool {
    recorded == observed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 4,
))]
pub(crate) fn pool_limit() -> usize {
    4
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 2,
))]
pub(crate) fn budget_seconds() -> u64 {
    2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lag(micros), out >= 0,
))]
pub(crate) fn bounded_lag(micros: u64) -> i64 {
    if micros > i64::MAX as u64 { i64::MAX } else { micros as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires behind >= 0,
    ensures out == latest(wall, behind as int),
))]
pub(crate) fn advance(wall: i64, behind: i64) -> i64 {
    if wall > i64::MAX - behind { i64::MAX } else { wall + behind }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == latest(wall, lag(micros)), out >= wall,
))]
pub(crate) fn hold_until(wall: i64, micros: u64) -> i64 {
    advance(wall, bounded_lag(micros))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ == "No pool of the cell answered with keeper time"@,
))]
pub(crate) fn unwitnessed() -> &'static str {
    "No pool of the cell answered with keeper time"
}
