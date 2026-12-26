//! Empty segment placement, recovery of an uncertain birth and the evidence of a roll.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn agrees(named: Option<u128>, writer: Option<u128>) -> bool {
    writer is Some && named == writer
}

pub open spec fn age(ms: u128) -> u64 {
    if ms > u64::MAX { u64::MAX } else { ms as u64 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Some(0u64),
))]
pub(crate) fn empty_end() -> Option<u64> {
    Some(0)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match read { Some(head) => Ok(head), None => Err(failure) },
))]
pub(crate) fn after_birth<H, E>(read: Option<H>, failure: E) -> Result<H, E> {
    match read { Some(head) => Ok(head), None => Err(failure) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == agrees(named, writer),
))]
pub(crate) fn named_writer(named: Option<u128>, writer: Option<u128>) -> bool {
    match writer { Some(id) => named == Some(id), None => false }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if agrees(named, writer) { writer } else { None },
))]
pub(crate) fn installed(named: Option<u128>, writer: Option<u128>) -> Option<u128> {
    if named_writer(named, writer) { writer } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == age(elapsed),
))]
pub(crate) fn millis(elapsed: u128) -> u64 {
    if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if took { last } else { None },
))]
pub(crate) fn repeat<T>(took: bool, last: Option<T>) -> Option<T> {
    if took { last } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (began, false),
))]
pub(crate) fn started<T>(began: T) -> (T, bool) {
    (began, false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (began, true),
))]
pub(crate) fn confirmed<T>(began: T) -> (T, bool) {
    (began, true)
}
