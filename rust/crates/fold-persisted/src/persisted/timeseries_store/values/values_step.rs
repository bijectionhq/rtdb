//! Which values of a series checkpoint stand by their commitment, and what holding or reading one costs.
//!
//! `verification/verus/w39_c01_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn committed(origin: u64, through: u64) -> bool { 0 < origin <= through }

pub(super) open spec fn capped(sum: int, most: int) -> int { if sum <= most { sum } else { most } }

}

/// Whether a sample written at `origin` names its value by a commitment, in a checkpoint through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> committed(origin, through)))]
pub(super) fn is_committed(origin: u64, through: u64) -> bool {
    origin != 0 && origin <= through
}

/// Whether a block was projected by an earlier checkpoint, the one through `through`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> created <= through))]
pub(super) fn is_projected(created: u64, through: u64) -> bool {
    created <= through
}

/// What reading a value of `length` bytes into a sample takes: the page, the sample's own copy, and the scratch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(2 * length + scratch, u64::MAX as int)))]
pub(super) fn read_charge(length: u64, scratch: u64) -> u64 {
    if length > u64::MAX / 2 { return u64::MAX; }
    let twice = length * 2;
    if twice > u64::MAX - scratch { u64::MAX } else { twice + scratch }
}

/// What the projections hold with one more, of these parts.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out as int == capped(held + fixed + block + slots, usize::MAX as int),
))]
pub(super) fn held_with(held: usize, fixed: usize, block: usize, slots: usize) -> usize {
    if held > usize::MAX - fixed { return usize::MAX; }
    let first = held + fixed;
    if first > usize::MAX - block { return usize::MAX; }
    let second = first + block;
    if second > usize::MAX - slots { usize::MAX } else { second + slots }
}

/// Whether every block has its inline extent.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> extents == blocks))]
pub(super) fn is_paired(extents: usize, blocks: usize) -> bool {
    extents == blocks
}

/// Whether a value directory at `through` is of the cut of the series. Without a series there is none to differ from.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (!empty ==> at == through)))]
pub(super) fn is_same_cut(empty: bool, at: u64, through: u64) -> bool {
    empty || at == through
}

/// Whether the series name each of the `stored` values, where each of the `named` ones is stored.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires named <= stored,
    ensures out <==> !(named < stored),
))]
pub(super) fn reaches_all(named: usize, stored: usize) -> bool {
    named == stored
}

/// A floor without tables has no value origins, so its header stays at zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if tables { through } else { 0u64 },
))]
pub(super) fn directory_cut(tables: bool, through: u64) -> u64 {
    if tables { through } else { 0 }
}
