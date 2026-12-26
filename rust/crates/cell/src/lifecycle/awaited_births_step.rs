//! Review expiry, gauge capacity and the fold over waiting births.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clamped(delta: int) -> int {
    if delta < i64::MIN { i64::MIN as int } else if delta > i64::MAX { i64::MAX as int } else { delta }
}

pub open spec fn current(delta: int, lifetime: i64) -> bool { delta < lifetime }

pub open spec fn retained(replaced: bool, fresh: bool) -> bool { !replaced && fresh }

pub open spec fn older(one: i64, other: i64) -> i64 { if one >= other { one } else { other } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == clamped(now - then),
))]
pub(crate) fn elapsed(now: i64, then: i64) -> i64 {
    let delta = now as i128 - then as i128;
    if delta < i64::MIN as i128 { i64::MIN }
    else if delta > i64::MAX as i128 { i64::MAX }
    else { delta as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> current(delta as int, lifetime),
))]
pub(crate) fn fresh(delta: i64, lifetime: i64) -> bool {
    delta < lifetime
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> retained(replaced, fresh),
))]
pub(crate) fn retain_review(replaced: bool, fresh: bool) -> bool {
    !replaced && fresh
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out * 1000 <= micros < (out + 1) * 1000,
))]
pub(crate) fn request_millis(micros: i64) -> i64 {
    if micros < 0 { -1 - (-(micros + 1)) / 1_000 } else { micros / 1_000 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > limit,
))]
pub(crate) fn needs_eviction(count: usize, limit: usize) -> bool {
    count > limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if now < asked { 0int } else { clamped(now - asked) },
))]
pub(crate) fn age(now: i64, asked: i64) -> i64 {
    let delta = elapsed(now, asked);
    if delta < 0 { 0 } else { delta }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count < usize::MAX,
    ensures out as int == count + 1,
))]
pub(crate) fn count_birth(count: usize) -> usize {
    count + 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == older(previous, age),
))]
pub(crate) fn oldest(previous: i64, age: i64) -> i64 {
    if previous > age { previous } else { age }
}
