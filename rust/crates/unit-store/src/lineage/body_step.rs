//! Canonical lowercase edge keys in lineage manifests.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]
#![allow(clippy::indexing_slicing, reason = "The step contracts bound each index.")]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn decimal(byte: u8) -> bool {
    48 <= byte <= 57
}

pub open spec fn letter(byte: u8) -> bool {
    97 <= byte <= 102
}

pub open spec fn value(byte: u8) -> Option<u8> {
    if decimal(byte) { Some((byte - 48) as u8) }
    else if letter(byte) { Some((byte - 87) as u8) }
    else { None }
}

pub open spec fn decoded(high: u8, low: u8) -> Option<u8> {
    match (value(high), value(low)) {
        (Some(h), Some(l)) => Some((16 * h + l) as u8),
        _ => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (length == 32),
))]
pub(crate) fn key_width(length: usize) -> bool {
    length == 32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decimal(byte),
))]
pub(crate) fn is_decimal(byte: u8) -> bool {
    byte >= 48 && byte <= 57
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == letter(byte),
))]
pub(crate) fn is_letter(byte: u8) -> bool {
    byte >= 97 && byte <= 102
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == value(byte), out matches Some(n) ==> n < 16,
))]
pub(crate) fn nibble(byte: u8) -> Option<u8> {
    if is_decimal(byte) { Some(byte - 48) }
    else if is_letter(byte) { Some(byte - 87) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires high < 16, low < 16,
    ensures out == 16 * high + low,
))]
pub(crate) fn combine(high: u8, low: u8) -> u8 {
    high * 16 + low
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == decoded(high, low),
))]
pub(crate) fn octet(high: u8, low: u8) -> Option<u8> {
    match (nibble(high), nibble(low)) {
        (Some(h), Some(l)) => Some(combine(h, l)),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 16,
    ensures out == 2 * index, out + 1 < 32,
))]
pub(crate) fn pair_start(index: usize) -> usize {
    index * 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires key@.len() == 32, index < 16,
    ensures out == decoded(key@[2 * index], key@[2 * index + 1]),
))]
pub(crate) fn key_byte(key: &[u8], index: usize) -> Option<u8> {
    let start = pair_start(index);
    octet(key[start], key[start + 1])
}
