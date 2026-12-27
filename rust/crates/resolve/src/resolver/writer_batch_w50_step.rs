//! Keep the original IID with each known locality and omit absent values.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn entry<I, L>(iid: I, locality: Option<L>) -> Option<(I, L)> {
    match locality {
        None => None,
        Some(value) => Some((iid, value)),
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == entry(iid, locality),
))]
pub(super) fn located<I, L>(iid: I, locality: Option<L>) -> Option<(I, L)> {
    match locality {
        Some(value) => Some((iid, value)),
        None => None,
    }
}
