//! Intrinsic history coverage, working space and publication limits.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn missing(covered: bool) -> bool { !covered }

pub open spec fn current(format: Option<u32>, expected: u32, owner: bool, ordinal: u32, builtin: u32) -> bool {
    format == Some(expected) && owner && ordinal == builtin
}

pub open spec fn publish(owner: Option<bool>) -> bool { owner == Some(true) }

pub open spec fn scratch(data: u64, metadata: u64) -> int {
    let charge = (data + metadata) * 2 + 1048576;
    if charge > u64::MAX { u64::MAX as int } else { charge }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == missing(covered),
))]
pub(crate) fn needs_build(covered: bool) -> bool {
    !covered
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == !current(format, expected, owner, ordinal, builtin),
))]
pub(crate) fn retire_history(format: Option<u32>, expected: u32, owner: bool, ordinal: u32, builtin: u32) -> bool {
    format != Some(expected) || !owner || ordinal != builtin
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == scratch(data, metadata),
))]
pub(crate) fn scratch_limit(data: u64, metadata: u64) -> u64 {
    let charge = input_bytes(data, metadata) * 2 + 1_048_576;
    if charge > u64::MAX as u128 { u64::MAX } else { charge as u64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if cap <= available / 8 { cap as int } else { (available / 8) as int },
))]
pub(crate) fn metadata_budget(cap: usize, available: usize) -> usize {
    let share = available / 8;
    if cap <= share { cap } else { share }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == publish(owner),
))]
pub(crate) fn can_publish(owner: Option<bool>) -> bool {
    matches!(owner, Some(true))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == format as int,
))]
pub(crate) fn definition_version(format: u32) -> i64 {
    format as i64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == 1,
))]
pub(crate) fn read_pattern() -> u32 {
    1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == data + metadata,
))]
pub(crate) fn input_bytes(data: u64, metadata: u64) -> u128 {
    data as u128 + metadata as u128
}
