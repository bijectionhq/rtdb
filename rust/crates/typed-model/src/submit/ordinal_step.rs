//! When a receipt may name the submitted slot of a mutation, and when it must not be told at all.
//!
//! `verification/verus/w26_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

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
