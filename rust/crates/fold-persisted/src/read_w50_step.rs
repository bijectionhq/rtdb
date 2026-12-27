//! An unknown erase position cannot certify a published text epoch at a historical cut.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn covered(version: Option<u64>, at: u64) -> bool {
    version matches Some(v) && v <= at
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !covered(version, at),
))]
pub(super) fn outside_cut(version: Option<u64>, at: u64) -> bool {
    match version {
        None => true,
        Some(v) => v > at,
    }
}
