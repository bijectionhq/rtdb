//! Reclamation cadence, ranked leadership and witness selection.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn draining(result: Option<bool>, prior: bool) -> bool {
    match result { None => prior, Some(more) => more }
}

pub open spec fn retry(result: Option<bool>, prior: bool) -> bool {
    result is None && prior
}

pub open spec fn chosen<T>(best: Option<T>, candidate: T, prefer: bool) -> Option<T> {
    if prefer { Some(candidate) }
    else { best }
}

pub open spec fn eligible(best: Option<i64>, lower: i64, covers: bool) -> bool {
    covers && match best { None => true, Some(old) => old <= lower }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == draining(result, prior),
))]
pub(crate) fn next_drain(result: Option<bool>, prior: bool) -> bool {
    match result { Some(more) => more, None => prior }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == retry(result, prior),
))]
pub(crate) fn retry_soon(result: Option<bool>, prior: bool) -> bool {
    prior && result.is_none()
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires retrying ==> drain,
    ensures out == if retrying { delayed } else if drain { busy } else { idle },
))]
pub(crate) fn wait_for<T>(drain: bool, retrying: bool, idle: T, busy: T, delayed: T) -> T {
    if retrying { delayed } else if drain { busy } else { idle }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (instance && node),
))]
pub(crate) fn ranked_member(instance: bool, node: bool) -> bool {
    instance && node
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if unchanged { Some(authority) } else { None },
))]
pub(crate) fn stable_authority<T>(authority: T, unchanged: bool) -> Option<T> {
    if unchanged { Some(authority) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ranked == Some(expected)),
))]
pub(crate) fn holds_authority(expected: u128, ranked: Option<u128>) -> bool {
    match ranked { Some(id) => id == expected, None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == eligible(best, lower, covers),
))]
pub(crate) fn prefer_partial(best: Option<i64>, lower: i64, covers: bool) -> bool {
    covers && match best { None => true, Some(old) => lower >= old }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == chosen(best, candidate, prefer),
))]
pub(crate) fn take_witness<T>(best: Option<T>, candidate: T, prefer: bool) -> Option<T> {
    if prefer { Some(candidate) } else { best }
}
