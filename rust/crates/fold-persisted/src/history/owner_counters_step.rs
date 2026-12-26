//! Admission, accumulation, visibility and scheduling of retained owner counters.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn can_add(valid: bool, at: i64, end: i64) -> bool {
    at < end && valid
}

pub open spec fn fresh(amount: u128, closes: i64) -> (u128, i64, u32) {
    (amount, closes, 0u32)
}

pub open spec fn index_of(pending: Option<(u128, i64, u32)>) -> (Option<i64>, bool) {
    match pending { Some(p) => (Some(p.1), p.2 == 0), None => (None, false) }
}

pub open spec fn advances(previous: Option<u64>, next: u64) -> bool {
    previous is None || previous->0 < next
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == index_of(pending),
))]
pub(super) fn noted(pending: Option<(u128, i64, u32)>) -> (Option<i64>, bool) {
    match pending {
        Some((_, due, tries)) => (Some(due), tries == 0),
        None => (None, false),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == can_add(valid, at, end),
))]
pub(super) fn accepts_add(valid: bool, at: i64, end: i64) -> bool {
    valid && at < end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> previous + delta <= u128::MAX,
        out matches Some(total) ==> total == previous + delta,
))]
pub(super) fn add_amount(previous: u128, delta: u64) -> Option<u128> {
    let increment = delta as u128;
    if previous > u128::MAX - increment { None } else { Some(previous + increment) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fresh(amount, closes),
))]
pub(super) fn new_pending(amount: u128, closes: i64) -> (u128, i64, u32) {
    (amount, closes, 0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (closes, Some((amount, 0u32))),
))]
pub(super) fn batch_standing(closes: i64, amount: u128) -> (i64, Option<(u128, u32)>) {
    (closes, Some((amount, 0)))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == advances(previous, version),
))]
pub(super) fn can_enter(previous: Option<u64>, version: u64) -> bool {
    match previous {
        None => true,
        Some(last) => last < version,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if more { last } else { None },
))]
pub(super) fn page_cursor<T>(more: bool, last: Option<T>) -> Option<T> {
    if more { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if all_local { earliest } else { Some(0i64) },
))]
pub(super) fn next_due(all_local: bool, earliest: Option<i64>) -> Option<i64> {
    if all_local { earliest } else { Some(0) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !only_retired,
))]
pub(super) fn keep_history(only_retired: bool) -> bool {
    !only_retired
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> serving == owner,
))]
pub(super) fn serves_owner(serving: u32, owner: u32) -> bool {
    serving == owner
}
