//! Bounds on reading the first replacement frame.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    !out <==> tip < first,
))]
pub(super) fn birth_reachable(tip: u64, first: u64) -> bool {
    first <= tip
}
