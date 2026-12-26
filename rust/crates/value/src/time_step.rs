//! Big-endian row identity and the tie breakers of a merged page read.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn joined(high: int, low: int, radix: int) -> int {
    high * radix + low
}

pub open spec fn pair_value(bytes: [u8; 2]) -> int {
    joined(bytes[0] as int, bytes[1] as int, 256)
}

pub open spec fn word_value(bytes: [u8; 4]) -> int {
    joined(pair_value([bytes[0], bytes[1]]), pair_value([bytes[2], bytes[3]]), 65536)
}

pub open spec fn half_value(bytes: [u8; 8]) -> int {
    joined(word_value([bytes[0], bytes[1], bytes[2], bytes[3]]), word_value([bytes[4], bytes[5], bytes[6], bytes[7]]), 4294967296)
}

pub open spec fn iid_value(bytes: [u8; 16]) -> int {
    joined(half_value([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]]), half_value([bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]]), 18446744073709551616)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == pair_value(bytes),
))]
pub(crate) fn read_pair(bytes: [u8; 2]) -> u16 {
    (bytes[0] as u16) * 256 + bytes[1] as u16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(high as int, low as int, 65536),
))]
pub(crate) fn join_word(high: u16, low: u16) -> u32 {
    (high as u32) * 65536 + low as u32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == word_value(bytes),
))]
pub(crate) fn read_word(bytes: [u8; 4]) -> u32 {
    let high = read_pair([bytes[0], bytes[1]]);
    let low = read_pair([bytes[2], bytes[3]]);
    join_word(high, low)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(high as int, low as int, 4294967296),
))]
pub(crate) fn join_half(high: u32, low: u32) -> u64 {
    (high as u64) * 4294967296 + low as u64
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == half_value(bytes),
))]
pub(crate) fn read_half(bytes: [u8; 8]) -> u64 {
    let high = read_word([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let low = read_word([bytes[4], bytes[5], bytes[6], bytes[7]]);
    join_half(high, low)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(high as int, low as int, 18446744073709551616),
))]
pub(crate) fn join_iid(high: u64, low: u64) -> u128 {
    (high as u128) * 18446744073709551616 + low as u128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == iid_value(bytes),
))]
pub(crate) fn read_iid(bytes: [u8; 16]) -> u128 {
    let high = read_half([bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7]]);
    let low = read_half([bytes[8], bytes[9], bytes[10], bytes[11], bytes[12], bytes[13], bytes[14], bytes[15]]);
    join_iid(high, low)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out.0 == iid_value(iid), out.1 == time, out.2 == order,
        out.3 == source, out.4 == row, out.5 == page,
))]
pub(crate) fn row_rank(
    iid: [u8; 16], time: i64, order: (u128, u64), source: usize, row: usize, page: usize,
) -> (u128, i64, (u128, u64), usize, usize, usize) {
    (read_iid(iid), time, order, source, row, page)
}
