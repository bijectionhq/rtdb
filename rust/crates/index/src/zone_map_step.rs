//! Salted label bits, consecutive place reuse and zone pruning inputs.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn position(first: u8) -> u8 { first & 63u8 }

pub(crate) open spec fn bit_at(slot: u8) -> u64 { 1u64 << slot }

pub(crate) open spec fn combined(bits: u64, bit: u64) -> u64 { bits | bit }

pub(crate) open spec fn remembered<T>(prior: Option<T>, matches_prefix: bool) -> Option<T> {
    if !matches_prefix { None } else { prior }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == bytes as int,
))]
pub(crate) fn label_length(bytes: usize) -> u64 {
    bytes as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == position(first), out < 64,
))]
pub(crate) fn label_slot(first: u8) -> u8 {
    #[cfg(verus_keep_ghost)]
    proof! { assert((first & 63u8) < 64u8) by (bit_vector); }
    first & 63u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires slot < 64,
    ensures out == bit_at(slot),
))]
pub(crate) fn label_bit(slot: u8) -> u64 {
    1u64 << slot
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == combined(bits, bit),
))]
pub(crate) fn include_label(bits: u64, bit: u64) -> u64 {
    bits | bit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == remembered(prior, matches_prefix),
))]
pub(crate) fn reuse<T>(prior: Option<T>, matches_prefix: bool) -> Option<T> {
    if matches_prefix { prior } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (bytes > 0),
))]
pub(crate) fn placed(bytes: usize) -> bool {
    bytes != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == from, out.1 == to,
))]
pub(crate) fn interval(from: i64, to: i64) -> (i64, i64) {
    (from, to)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !empty,
))]
pub(crate) fn bypass_allowed(empty: bool) -> bool {
    !empty
}
