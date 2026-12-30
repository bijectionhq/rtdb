//! Partition bounds and optional storage key components.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn valid_partition(part: u32, count: u32) -> bool { part < count }

pub open spec fn directory(part: u32, count: u32) -> Option<u32> {
    if count != 1 { Some(part) } else { None }
}

pub open spec fn position(value: i64) -> Option<u64> {
    if value < 0 { None } else { Some(value as u64) }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0u32, 1u32),
))]
pub(crate) fn single_partition() -> (u32, u32) {
    (0, 1)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (count > 0),
))]
pub(crate) fn has_partitions(count: u32) -> bool {
    count != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires count > 0,
    ensures out <==> valid_partition(part, count),
))]
pub(crate) fn in_range(part: u32, count: u32) -> bool {
    part < count
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires value >= 0,
    ensures out as int == value as int,
))]
pub(crate) fn unsigned_position(value: i64) -> u64 {
    value as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(value),
))]
pub(crate) fn storage_position(value: i64) -> Option<u64> {
    if value < 0 { None } else { Some(unsigned_position(value)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if epoch == 0 { None } else { Some(epoch) },
))]
pub(crate) fn epoch_suffix(epoch: u64) -> Option<u64> {
    if epoch > 0 { Some(epoch) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == directory(part, count),
))]
pub(crate) fn partition_directory(part: u32, count: u32) -> Option<u32> {
    if count == 1 { None } else { Some(part) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0),
))]
pub(crate) fn use_prefix(length: usize) -> bool {
    length != 0
}
