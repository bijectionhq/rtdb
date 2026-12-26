//! Carry admission, count accumulation and the final signed total boundary.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn admitted_at(at: i64, until: i64) -> bool { at < until }

pub open spec fn earliest(pending: Option<i64>, at: i64) -> i64 {
    match pending { Some(old) => if old < at { old } else { at }, None => at }
}

pub open spec fn limit(negative: bool) -> i128 { if negative { i128::MIN } else { i128::MAX } }

pub open spec fn observed(exact: Option<i128>, clamp: bool, negative: bool) -> Option<i128> {
    if exact is None && clamp { Some(limit(negative)) } else { exact }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (!all && labelled),
))]
pub(crate) fn needs_label(all: bool, labelled: bool) -> bool {
    !all && labelled
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (all || admitted),
))]
pub(crate) fn carry_allowed(all: bool, admitted: bool) -> bool {
    all || admitted
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == admitted_at(at, until),
))]
pub(crate) fn in_window(at: i64, until: i64) -> bool {
    at < until
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == earliest(pending, at),
))]
pub(crate) fn first_pending(pending: Option<i64>, at: i64) -> i64 {
    match pending {
        Some(old) if old < at => old,
        _ => at,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> count + kept <= u64::MAX,
        out matches Some(n) ==> n == count + kept,
))]
pub(crate) fn add_count(count: u64, kept: u64) -> Option<u64> {
    if kept > u64::MAX - count { None } else { Some(count + kept) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> (0 <= rows <= u64::MAX),
        out matches Some(n) ==> n == rows,
))]
pub(crate) fn row_count(rows: i128) -> Option<u64> {
    if rows < 0 || rows > u64::MAX as i128 { None } else { Some(rows as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == limit(negative),
))]
pub(crate) fn boundary(negative: bool) -> i128 {
    if negative { i128::MIN } else { i128::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == observed(exact, clamp, negative),
))]
pub(crate) fn observe(exact: Option<i128>, clamp: bool, negative: bool) -> Option<i128> {
    match exact {
        Some(value) => Some(value),
        None if clamp => Some(boundary(negative)),
        None => None,
    }
}
