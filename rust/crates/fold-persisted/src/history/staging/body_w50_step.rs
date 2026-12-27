//! A staged body must fit a contiguous buffer and agree with its declared byte count.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn fits(declared: u64, limit: u64) -> bool {
    limit >= declared
}

pub(super) open spec fn exact(actual: u64, declared: u64) -> bool {
    declared == actual
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == fits(declared, limit)))]
pub(super) fn addressable(declared: u64, limit: u64) -> bool {
    declared <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == exact(actual, declared)))]
pub(super) fn length_matches(actual: u64, declared: u64) -> bool {
    actual == declared
}
