//! Identifier iteration and chunk headers for segment bitmaps.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn header(payload: u64, tag: u64) -> u64 {
    (payload << 2) | tag
}

pub open spec fn remaining(bits: u64) -> bool { bits != 0 }

pub open spec fn rest(bits: u64) -> u64 {
    bits & ((bits - 1) as u64)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == words as int * 64,
))]
pub(crate) fn fill_size(words: u64) -> u128 {
    (words as u128) * 64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == ((word << 6) | (bit as u64)),
))]
pub(crate) fn segment_id(word: u64, bit: u8) -> u64 {
    (word << 6) | (bit as u64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires end <= start,
    ensures out as int == start as int - end as int,
))]
pub(crate) fn word_gap(start: u64, end: u64) -> u64 {
    start - end
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (population == 1),
))]
pub(crate) fn singleton(population: u32) -> bool {
    population == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == header(bit as u64, tag),
))]
pub(crate) fn single_header(bit: u32, tag: u64) -> u64 {
    ((bit as u64) << 2) | tag
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == header(words, tag),
))]
pub(crate) fn fill_header(words: u64, tag: u64) -> u64 {
    (words << 2) | tag
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (remaining(bits)),
))]
pub(crate) fn has_bit(bits: u64) -> bool {
    bits != 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires bits > 0,
    ensures out == rest(bits),
))]
pub(crate) fn remove_first(bits: u64) -> u64 {
    bits & (bits - 1)
}
