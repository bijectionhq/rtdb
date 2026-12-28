//! Length frames, keeper identifiers and confirmation in the loss statement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bit_byte(value: bool) -> u8 { if value { 1 } else { 0 } }

pub open spec fn words(id: u128) -> (u64, u64) { ((id >> 64) as u64, id as u64) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == count as u64,
))]
pub(crate) fn frame_length(count: usize) -> u64 {
    count as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == words(id).0,
))]
pub(crate) fn keeper_high(id: u128) -> u64 {
    (id >> 64) as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == words(id).1,
))]
pub(crate) fn keeper_low(id: u128) -> u64 {
    id as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == words(id),
))]
pub(crate) fn keeper_words(id: u128) -> (u64, u64) {
    (keeper_high(id), keeper_low(id))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bit_byte(value),
))]
pub(crate) fn flag(value: bool) -> u8 {
    if value { 1 } else { 0 }
}
