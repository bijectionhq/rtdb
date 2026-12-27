//! How many bytes one row holds in memory.
//!
//! `verification/verus/w41_c09_steps` mounts this file and `rust/crates/typed-model` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// A sum that passes `usize` stays at its greatest value.
pub(super) open spec fn most(sum: int) -> usize { if sum <= usize::MAX { sum as usize } else { usize::MAX } }
}

/// The bytes of a row: its own `slot`, its `place`, its `id`, and what its `units` and `fields` hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == most(slot + place + id + units + fields)))]
pub(super) fn row_bytes(slot: usize, place: usize, id: usize, units: usize, fields: usize) -> usize {
    let sum = slot as u128 + place as u128 + id as u128 + units as u128 + fields as u128;
    if sum <= usize::MAX as u128 { sum as usize } else { usize::MAX }
}
