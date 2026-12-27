//! Fork depth and the lexicographic time and version bound on inherited rows.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(super) open spec fn below(time: i64, version: u64, root_time: i64, root_version: u64) -> bool {
    time < root_time || (time == root_time && version < root_version)
}

pub(super) open spec fn capped(time: i64, version: u64, root_time: i64, root_version: u64, valid: bool) -> bool {
    valid || below(time, version, root_time, root_version)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == capped(time, version, root_time, root_version, valid),
))]
pub(super) fn cap_required(time: i64, version: u64, root_time: i64, root_version: u64, valid: bool) -> bool {
    valid || time < root_time || (time == root_time && version < root_version)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> depth == u32::MAX,
        out matches Some(next) ==> next as int == depth as int + 1,
))]
pub(super) fn child_depth(depth: u32) -> Option<u32> {
    if depth == u32::MAX { None } else { Some(depth + 1) }
}
