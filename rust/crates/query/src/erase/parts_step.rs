//! Erase record sizes, deferral thresholds and operation positions.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn charged(used: u64, more: u64) -> int {
    if used + more > u64::MAX { u64::MAX as int } else { used + more }
}

pub open spec fn fits(used: u64, budget: u64) -> bool {
    budget >= used
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires unit + key + 64 <= usize::MAX,
    ensures out == unit + key + 64,
))]
pub(crate) fn posting_bytes(unit: usize, key: usize) -> usize {
    unit + key + 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 384 + 4 * key + postings <= usize::MAX, 384 + 4 * key + postings <= u64::MAX,
    ensures out == 384 + 4 * key + postings,
))]
pub(crate) fn row_size(key: usize, postings: usize) -> u64 {
    (384 + 4 * key + postings) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 2 * key + 128 <= usize::MAX, 2 * key + 128 <= u64::MAX,
    ensures out == 2 * key + 128,
))]
pub(crate) fn expiry_size(key: usize) -> u64 {
    (2 * key + 128) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == charged(used, more),
))]
pub(crate) fn charge(used: u64, more: u64) -> u64 {
    if used > u64::MAX - more { u64::MAX } else { used + more }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if size * count > u64::MAX { u64::MAX as int } else { size * count },
))]
pub(crate) fn repeated(size: u64, count: u64) -> u64 {
    match size.checked_mul(count) { Some(bytes) => bytes, None => u64::MAX }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == fits(used, budget),
))]
pub(crate) fn keep_batch(used: u64, budget: u64) -> bool {
    used <= budget
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if total + count > usize::MAX { usize::MAX as int } else { total + count },
))]
pub(crate) fn more_versions(total: usize, count: usize) -> usize {
    if count > usize::MAX - total { usize::MAX } else { total + count }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires removed <= position,
    ensures out + removed == position,
))]
pub(crate) fn shifted(position: usize, removed: usize) -> usize {
    position - removed
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (versions > 0),
))]
pub(crate) fn has_deferred(versions: usize) -> bool {
    versions != 0
}
