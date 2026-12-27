//! Consecutive place reuse and zone pruning inputs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn remembered<T>(prior: Option<T>, matches_prefix: bool) -> Option<T> {
    if !matches_prefix { None } else { prior }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remembered(prior, matches_prefix),
))]
pub(crate) fn reuse<T>(prior: Option<T>, matches_prefix: bool) -> Option<T> {
    if matches_prefix { prior } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn placed(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == from, out.1 == to,
))]
pub(crate) fn interval(from: i64, to: i64) -> (i64, i64) {
    (from, to)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn bypass_allowed(empty: bool) -> bool {
    !empty
}
