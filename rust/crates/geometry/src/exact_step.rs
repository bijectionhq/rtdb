//! Retained rational sizes and the scratch and work reservations for exact arithmetic.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn cap(n: int) -> usize {
    if n > usize::MAX { usize::MAX } else { n as usize }
}

pub open spec fn storage(bits: usize) -> usize {
    cap(128 + 4 * ((bits + 7) / 8))
}

pub open spec fn binary_shift(field: u16, trailing: u8) -> int {
    (if field == 0 { -1074int } else { field - 1075 }) + trailing
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if numerator + denominator > u64::MAX { u64::MAX as int } else { numerator + denominator },
))]
pub(super) fn combined_bits(numerator: u64, denominator: u64) -> u64 {
    if numerator > u64::MAX - denominator { u64::MAX } else { numerator + denominator }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= numerator, out >= denominator, out == numerator || out == denominator,
))]
pub(super) fn precision(numerator: u64, denominator: u64) -> u64 {
    if numerator > denominator { numerator } else { denominator }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (bits + 7) / 8,
))]
pub(super) fn octets(bits: usize) -> usize {
    if bits == 0 { 0 } else { 1 + (bits - 1) / 8 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == storage(bits),
))]
pub(super) fn retained(bits: usize) -> usize {
    let bytes = octets(bits);
    if bytes > (usize::MAX - 128) / 4 { usize::MAX } else { 128 + bytes * 4 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if bits == 0 { 1int } else { (bits + 63) / 64 },
))]
pub(super) fn words(bits: usize) -> usize {
    if bits == 0 { 1 } else { 1 + (bits - 1) / 64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(words * words),
))]
pub(super) fn square(words: usize) -> usize {
    match words.checked_mul(words) {
        Some(area) => area,
        None => usize::MAX,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(32 * (cap(words * words) as int)),
))]
pub(super) fn work_units(words: usize) -> usize {
    let area = square(words);
    if area > usize::MAX / 32 { usize::MAX } else { area * 32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cap(2048 * words + 1024),
))]
pub(super) fn scratch(words: usize) -> usize {
    if words > (usize::MAX - 1024) / 2048 { usize::MAX } else { words * 2048 + 1024 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires fraction < 4503599627370496,
    ensures out == if field == 0 { fraction as int } else { fraction + 4503599627370496 },
))]
pub(super) fn mantissa(field: u16, fraction: u64) -> u64 {
    if field == 0 { fraction } else { fraction + (1u64 << 52) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binary_shift(field, trailing),
))]
pub(super) fn shift(field: u16, trailing: u8) -> i32 {
    let bias = if field == 0 { -1074 } else { field as i32 - 1075 };
    bias + trailing as i32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift <= 66000,
    ensures out == width - trailing + (if shift > 0 { shift as int } else { 0int }),
))]
pub(super) fn numerator_bits(width: u8, trailing: u8, shift: i32) -> i32 {
    width as i32 - trailing as i32 + if shift > 0 { shift } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires shift >= -1074,
    ensures out == if shift < 0 { 1 - shift } else { 1int },
))]
pub(super) fn denominator_bits(shift: i32) -> i32 {
    if shift < 0 { 1 - shift } else { 1 }
}
