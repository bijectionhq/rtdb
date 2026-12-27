//! What the groups of an aggregate are charged. A sum that leaves its range stays at the greatest amount, which no budget admits.
//!
//! `verification/verus/w35_c06_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// An amount of memory of this process.
pub open spec fn within_size(bytes: int) -> int {
    if bytes > usize::MAX { usize::MAX as int } else { bytes }
}

/// An amount that a budget is asked for.
pub open spec fn within_charge(bytes: int) -> int {
    if bytes > u64::MAX { u64::MAX as int } else { bytes }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_size(left + right)))]
pub(crate) fn joined_size(left: usize, right: usize) -> usize {
    if right <= usize::MAX - left { left + right } else { usize::MAX }
}

/// What one group holds beyond the values of its key: its `entry` in the map, the `group` that it becomes, and the
/// bytes `each` for each of its `measures`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_size(entry + group + measures * each)))]
pub(crate) fn group_size(entry: usize, group: usize, measures: usize, each: usize) -> usize {
    match measures.checked_mul(each) {
        Some(bytes) => joined_size(joined_size(entry, group), bytes),
        None => usize::MAX,
    }
}

/// What a key is charged before it is copied: the form that the map holds, and the one that is shown.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_charge(shown + shown)))]
pub(crate) fn key_charge(shown: u64) -> u64 {
    if shown <= u64::MAX - shown { shown + shown } else { u64::MAX }
}

/// What a set of distinct values holds once it took one more.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == within_charge(held + entry)))]
pub(crate) fn distinct_charge(held: u64, entry: u64) -> u64 {
    if entry <= u64::MAX - held { held + entry } else { u64::MAX }
}
