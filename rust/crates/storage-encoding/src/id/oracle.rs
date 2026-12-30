//! Deterministic identity corpus and range expectations, independent of the encoded bytes.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == {
        let a = state ^ (state << 13u64);
        let b = a ^ (a >> 7u64);
        b ^ (b << 17u64)
    },
))]
pub(super) fn next_word(state: u64) -> u64 {
    let left = state ^ (state << 13);
    let right = left ^ (left >> 7);
    right ^ (right << 17)
}

pub(super) enum Kind {
    Text,
    Keyword,
    Integer,
    Uuid,
    Binary,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (if word % 5 == 0 { Kind::Text }
        else if word % 5 == 1 { Kind::Keyword }
        else if word % 5 == 2 { Kind::Integer }
        else if word % 5 == 3 { Kind::Uuid }
        else { Kind::Binary }),
))]
pub(super) fn draw_kind(word: u64) -> Kind {
    match word % 5 {
        0 => Kind::Text,
        1 => Kind::Keyword,
        2 => Kind::Integer,
        3 => Kind::Uuid,
        _ => Kind::Binary,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= 4, out == word % 5,
))]
pub(super) fn short_length(word: u64) -> u64 {
    word % 5
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires index < 4,
    ensures out == ((word >> ((8 * index) as u64)) as u8),
))]
pub(super) fn short_byte(word: u64, index: u64) -> u8 {
    (word >> (8 * index)) as u8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 128, out == byte % 128,
))]
pub(super) fn ascii_byte(byte: u8) -> u8 {
    byte % 0x80
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out < 1000, out == word % 1000,
))]
pub(super) fn keyword_suffix(word: u64) -> u64 {
    word % 1000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((word as i64) >> ((distance % 64) as u64)),
))]
pub(super) fn draw_integer(word: u64, distance: u64) -> i64 {
    (word as i64) >> (distance % 64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (same_type && ascending),
))]
pub(super) fn valid_bounds(same_type: bool, ascending: bool) -> bool {
    ascending && same_type
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (at_or_above && below_end != Some(false)),
))]
pub(super) fn in_range(at_or_above: bool, below_end: Option<bool>) -> bool {
    match below_end {
        Some(below) => at_or_above && below,
        None => at_or_above,
    }
}
