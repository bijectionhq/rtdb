//! Bounds and wire shapes for the retained structural epoch line.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn whole(partitioned: bool, buckets: usize) -> bool {
    !partitioned && buckets == 0
}

pub open spec fn partition(partitioned: bool, buckets: usize, width: usize) -> bool {
    partitioned && buckets == width
}

pub open spec fn valid_change(partitioned: bool, bits: Option<u64>) -> bool {
    match bits {
        None => !partitioned,
        Some(mask) => partitioned && mask > 0,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (first != 0),
))]
pub(crate) fn truncated(first: u64) -> bool {
    first > 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (empty_line && empty_base),
))]
pub(crate) fn genesis(empty_line: bool, empty_base: bool) -> bool {
    empty_line && empty_base
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (domains <= limit),
))]
pub(crate) fn fits_domains(domains: usize, limit: usize) -> bool {
    domains <= limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (changes <= capacity),
))]
pub(crate) fn fits_history(changes: usize, capacity: usize) -> bool {
    changes <= capacity
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == whole(partitioned, buckets),
))]
pub(crate) fn whole_epoch(partitioned: bool, buckets: usize) -> bool {
    !partitioned && buckets == 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires width > 0,
    ensures out == partition(partitioned, buckets, width),
))]
pub(crate) fn bucket_epochs(partitioned: bool, buckets: usize, width: usize) -> bool {
    partitioned && buckets == width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == valid_change(partitioned, bits),
))]
pub(crate) fn change_allowed(partitioned: bool, bits: Option<u64>) -> bool {
    match bits {
        Some(mask) => partitioned && mask != 0,
        None => !partitioned,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same != Some(false)),
))]
pub(crate) fn shape_allowed(same: Option<bool>) -> bool {
    match same { Some(equal) => equal, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bits is Some),
))]
pub(crate) fn wire_partition(bits: Option<u64>) -> bool {
    match bits { None => false, Some(_) => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !empty,
))]
pub(crate) fn mask_present(empty: bool) -> bool {
    !empty
}
