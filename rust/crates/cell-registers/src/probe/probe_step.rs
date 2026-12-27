//! What a node remembers of its last probe.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn age(ms: u128) -> u64 {
    if ms > u64::MAX { u64::MAX } else { ms as u64 }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == age(elapsed),
))]
pub(crate) fn millis(elapsed: u128) -> u64 {
    if elapsed > u64::MAX as u128 { u64::MAX } else { elapsed as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if answered { last } else { None },
))]
pub(crate) fn repeat<T>(answered: bool, last: Option<T>) -> Option<T> {
    if answered { last } else { None }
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
