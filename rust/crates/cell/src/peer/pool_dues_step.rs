//! Ranked peer limits, bounded work and elapsed refusal reporting.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn clipped(value: int, limit: int) -> int {
    if value <= limit { value } else { limit }
}

pub open spec fn age(now: u64, since: u64) -> int {
    if now <= since { 0 } else { now - since }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> millis <= u64::MAX,
        out matches Some(value) ==> value == millis,
))]
pub(crate) fn checked_millis(millis: u128) -> Option<u64> {
    if millis <= u64::MAX as u128 { Some(millis as u64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(millis as int, u64::MAX as int),
))]
pub(crate) fn clock_millis(millis: u128) -> u64 {
    match checked_millis(millis) {
        Some(value) => value,
        None => u64::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> works <= u32::MAX,
        out matches Some(value) ==> value == works,
))]
pub(crate) fn checked_works(works: usize) -> Option<u32> {
    if works <= u32::MAX as usize { Some(works as u32) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(works as int, u32::MAX as int),
))]
pub(crate) fn work_count(works: usize) -> u32 {
    match checked_works(works) {
        Some(value) => value,
        None => u32::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == clipped(published as int, limit as int),
))]
pub(crate) fn candidate_count(published: usize, limit: usize) -> usize {
    if published < limit { published } else { limit }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == age(now, since),
))]
pub(crate) fn refusal_age(now: u64, since: u64) -> u64 {
    if now > since { now - since } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == millis / 60_000,
))]
pub(crate) fn whole_minutes(millis: u64) -> u64 {
    millis / 60_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> tells,
        out matches Some(minutes) ==> minutes == age(now, since) / 60_000,
))]
pub(crate) fn incident_minutes(tells: bool, now: u64, since: u64) -> Option<u64> {
    if tells { Some(whole_minutes(refusal_age(now, since))) } else { None }
}
