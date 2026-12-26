//! Length frames, keeper identifiers and custody fields in the loss statement.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn bit_byte(value: bool) -> u8 { if value { 1 } else { 0 } }

pub open spec fn stored(edep: Option<u64>) -> u64 {
    match edep { None => 0, Some(value) => value }
}

pub open spec fn bits(confirmed: bool, accepted: bool, present: bool) -> [u8; 3] {
    [bit_byte(confirmed), bit_byte(accepted), bit_byte(present)]
}

pub open spec fn suffix(confirmed: bool, accepted: bool, edep: Option<u64>) -> ([u8; 3], u64) {
    (bits(confirmed, accepted, edep is Some), stored(edep))
}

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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stored(edep),
))]
pub(crate) fn custody_word(edep: Option<u64>) -> u64 {
    match edep { Some(value) => value, None => 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == bits(confirmed, accepted, present),
))]
pub(crate) fn flags(confirmed: bool, accepted: bool, present: bool) -> [u8; 3] {
    [flag(confirmed), flag(accepted), flag(present)]
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == suffix(confirmed, accepted, edep),
))]
pub(crate) fn trailer(confirmed: bool, accepted: bool, edep: Option<u64>) -> ([u8; 3], u64) {
    (flags(confirmed, accepted, edep.is_some()), custody_word(edep))
}
