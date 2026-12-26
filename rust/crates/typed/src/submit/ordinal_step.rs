//! When a receipt may name the submitted slot of a mutation, and when it must not be told at all.
//!
//! `verification/verus/w26_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a disclosure can name its contributors. A condition has no mutations, and the crossing must be of the arm that is
/// named. `same_site` says so of the crossing, if there is one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !condition && same_site != Some(false),
))]
pub(super) fn discloses(condition: bool, same_site: Option<bool>) -> bool {
    match same_site {
        Some(same) => same && !condition,
        None => !condition,
    }
}

/// Whether every one of `physical` mutations kept a slot of its own among the `submitted` ones.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> physical == submitted))]
pub(super) fn keeps_each(physical: usize, submitted: usize) -> bool {
    physical == submitted
}

/// Whether the index of a refusal names a mutation. That of a condition names an add or a guard, which no map moves.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !condition))]
pub(super) fn names_mutation(condition: bool) -> bool {
    !condition
}

/// The ordinal of a mutation index, if one can hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(ordinal) ==> ordinal == index,
        out is None <==> index > u32::MAX,
))]
pub(super) fn ordinal_of(index: usize) -> Option<u32> {
    if index as u64 > 0xffff_ffff { None } else { Some(index as u32) }
}

/// The index that tells a submitted slot.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == slot))]
pub(super) fn index_of(slot: u32) -> usize {
    slot as usize
}
