//! Translate both ends of a half-open series range into the leaf page namespace.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn translated(base: int, first: int, end: int) -> (int, int) {
    (first + base, end + base)
}

}

/// Both ordinals are catalog high-water marks, including the exclusive end of a full catalog.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        base as int + first as int <= u64::MAX,
        base as int + end as int <= u64::MAX,
    ensures
        (out.0 as int, out.1 as int) == translated(base as int, first as int, end as int),
        (out.0 < out.1) <==> (first < end),
))]
pub(super) fn series_bounds(base: u64, first: u64, end: u64) -> (u64, u64) {
    (base + first, base + end)
}
