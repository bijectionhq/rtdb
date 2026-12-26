//! Cold row-group sizing, compression selection and checked allocation sizes.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn rows(archive: bool) -> usize { if archive { 65_536 } else { 16_384 } }

pub open spec fn level(fast: bool) -> i32 { if fast { 1 } else { 3 } }

pub open spec fn sampled(seed: u64) -> bool { seed % 8 == 0 }

pub open spec fn plain(bulk_seed: Option<u64>) -> bool {
    match bulk_seed { Some(seed) => !sampled(seed), None => false }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == rows(archive),
))]
pub(crate) const fn row_group_rows(archive: bool) -> usize {
    if archive { 65_536 } else { 16_384 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == level(fast),
))]
pub(crate) const fn zstd_level(fast: bool) -> i32 {
    if fast { 1 } else { 3 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (rows(archive), level(false)),
))]
pub(crate) const fn cold_options(archive: bool) -> (usize, i32) {
    (row_group_rows(archive), zstd_level(false))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (configured == level(false)),
))]
pub(crate) fn uses_scope(configured: i32) -> bool {
    configured == zstd_level(false)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> sampled(seed),
))]
pub(crate) fn production_sample(seed: u64) -> bool {
    seed % 8 == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> plain(bulk_seed),
))]
pub(crate) fn plain_run(bulk_seed: Option<u64>) -> bool {
    match bulk_seed {
        Some(seed) => !production_sample(seed),
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left + right <= usize::MAX { Some((left + right) as usize) } else { None },
))]
pub(crate) fn allocation_add(left: usize, right: usize) -> Option<usize> {
    left.checked_add(right)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if left * right <= usize::MAX { Some((left * right) as usize) } else { None },
))]
pub(crate) fn allocation_mul(left: usize, right: usize) -> Option<usize> {
    left.checked_mul(right)
}
