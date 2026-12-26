//! Control admission, roster read outcomes and the monotonic cache budget.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Failure {
    Unread,
    Missing,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn mode(certified: bool, cached: bool) -> Option<bool> {
    if !certified { None } else { Some(cached) }
}

pub open spec fn reusable(age: Option<u128>, budget: u128) -> bool {
    match age { Some(elapsed) => elapsed < budget, None => false }
}

pub open spec fn refresh(hit: Option<bool>) -> bool {
    hit != Some(true)
}
}

/// No lookup for an uncertified sender. Otherwise the mode says whether a cached read suffices.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == mode(certified, cached),
))]
pub(crate) fn read_mode(certified: bool, cached: bool) -> Option<bool> {
    if certified { Some(cached) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == refresh(hit),
))]
pub(crate) fn needs_roster(hit: Option<bool>) -> bool {
    match hit {
        Some(admitted) => !admitted,
        None => true,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match entry {
        Some(end) => out == Ok(end),
        None => out == Err(Failure::Missing),
    },
))]
pub(crate) fn entry_deadline(entry: Option<i64>) -> Result<i64, Failure> {
    match entry {
        Some(end) => Ok(end),
        None => Err(Failure::Missing),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures match read {
        Ok(Some(end)) => out == Ok(end),
        Ok(None) => out == Err(Failure::Missing),
        Err(()) => out == Err(Failure::Unread),
    },
))]
pub(crate) fn roster_deadline(read: Result<Option<i64>, ()>) -> Result<i64, Failure> {
    match read {
        Ok(entry) => entry_deadline(entry),
        Err(()) => Err(Failure::Unread),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == millis * 1_000_000,
))]
pub(crate) fn budget_nanos(millis: u64) -> u128 {
    (millis as u128) * 1_000_000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if elapsed < budget { budget - elapsed } else { 0 },
))]
pub(crate) fn unspent(elapsed: u128, budget: u128) -> u128 {
    if elapsed < budget { budget - elapsed } else { 0 }
}

/// A fresh-only request supplies no cached age.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == reusable(age, budget),
))]
pub(crate) fn age_allows(age: Option<u128>, budget: u128) -> bool {
    match age {
        Some(elapsed) => unspent(elapsed, budget) > 0,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires cached ==> call_requires(elapsed, ()),
    ensures !cached ==> out is None,
        cached ==> out is Some && call_ensures(elapsed, (), out->0),
))]
pub(crate) fn cache_age<F: FnOnce() -> u128>(cached: bool, elapsed: F) -> Option<u128> {
    if cached { Some(elapsed()) } else { None }
}
