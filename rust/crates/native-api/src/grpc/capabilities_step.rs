//! Wire order and narrowing of native service capabilities.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn wait_bound(ms: u128) -> u64 {
    if ms > u64::MAX { u64::MAX } else { ms as u64 }
}

pub open spec fn feature_order(read: i32, progress: i32, applied: i32) -> Seq<i32> {
    seq![read, progress, applied]
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (progress, applied),
))]
pub(super) fn change_features(progress: i32, applied: i32) -> (i32, i32) {
    (progress, applied)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out@ =~= feature_order(read, changes.0, changes.1),
))]
pub(super) fn features(read: i32, changes: (i32, i32)) -> [i32; 3] {
    [read, changes.0, changes.1]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == rows, out.1 == groups,
))]
pub(super) fn page_limits(rows: u32, groups: u32) -> (u32, u32) {
    (rows, groups)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (ms <= u64::MAX),
))]
pub(super) fn wait_fits(ms: u128) -> bool {
    ms <= u64::MAX as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wait_bound(ms),
))]
pub(super) fn wait_millis(ms: u128) -> u64 {
    if wait_fits(ms) { ms as u64 } else { u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bytes <= u32::MAX,
    ensures out as int == bytes as int,
))]
pub(super) fn key_bytes(bytes: usize) -> u32 {
    bytes as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires minimum <= u32::MAX, maximum <= u32::MAX,
    ensures out.0 as int == minimum as int, out.1 as int == maximum as int,
))]
pub(super) fn key_bounds(minimum: usize, maximum: usize) -> (u32, u32) {
    (key_bytes(minimum), key_bytes(maximum))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 0,
))]
pub(super) fn row_deadlines() -> u32 {
    0
}
