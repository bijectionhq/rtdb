//! Retained rational sizes and the scratch and work reservations for exact arithmetic.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{
    prelude::*,
    std_specs::bits::{axiom_u64_leading_zeros, axiom_u64_trailing_zeros, u64_leading_zeros, u64_trailing_zeros},
};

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

/// Nonzero coordinates retain the odd significand plus a power of two on one side of the fraction.
/// A zero of either sign takes the fixed reservation only.
pub open spec fn coordinate_storage(bits: u64) -> usize {
    let exponent = ((bits >> 52) & 2047u64) as u16;
    let fraction = bits & 0x000f_ffff_ffff_ffffu64;
    let significand = if exponent == 0 { fraction } else { (fraction + 4503599627370496) as u64 };
    if significand == 0 { storage(0) } else {
        let low = u64_trailing_zeros(significand);
        let odd_width = 64 - u64_leading_zeros(significand) - low;
        let scale = binary_shift(exponent, low as u8);
        let powers = if scale < 0 { -scale } else { scale };
        storage((odd_width + powers + 1) as usize)
    }
}

#[verifier::opaque]
pub open spec fn vector_prefix(raw: Seq<u64>, n: nat) -> int
    recommends n <= raw.len(),
    decreases n,
{
    if n == 0 { 0 }
    else { vector_prefix(raw, (n - 1) as nat) + coordinate_storage(raw[n - 1]) }
}

proof fn nonzero_width(value: u64)
    requires value != 0,
    ensures u64_leading_zeros(value) + u64_trailing_zeros(value) < 64,
{
    axiom_u64_leading_zeros(value);
    axiom_u64_trailing_zeros(value);
    let high = u64_leading_zeros(value) as u64;
    let low = u64_trailing_zeros(value) as u64;
    assert(add(high, low) <= 63) by (bit_vector)
        requires value >> sub(64, high) == 0, (value >> low) & 1 == 1, high <= 63, low <= 63;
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
    #[cfg(verus_keep_ghost)]
    proof! { assert((1u64 << 52) == 4503599627370496u64) by (bit_vector); }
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

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == coordinate_storage(bits), 128 <= out <= 700,
))]
pub(super) fn binary_bytes(bits: u64) -> usize {
    let field = ((bits >> 52) & 2047) as u16;
    let fraction = bits & 0x000f_ffff_ffff_ffff;
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(((bits >> 52) & 2047u64) <= 2047u64) by (bit_vector);
        assert((bits & 0x000f_ffff_ffff_ffffu64) < 4503599627370496u64) by (bit_vector);
    }
    let significand = mantissa(field, fraction);
    if significand == 0 { return retained(0); }
    #[cfg(verus_keep_ghost)]
    proof! { nonzero_width(significand); }
    let trailing = significand.trailing_zeros() as u8;
    let scale = shift(field, trailing);
    let numerator = numerator_bits((64 - significand.leading_zeros()) as u8, trailing, scale);
    retained((numerator + denominator_bits(scale)) as usize)
}

/// Reserve the whole vector before constructing its first rational.
#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the coordinate index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == cap(vector_prefix(raw@, raw@.len())),
        cap((128 * raw@.len()) as int) <= out <= cap((700 * raw@.len()) as int),
))]
pub(super) fn vector_bytes(raw: &[u64]) -> usize {
    let mut at = 0usize;
    let mut bytes = 0usize;
    #[cfg(verus_keep_ghost)]
    proof! { assert(vector_prefix(raw@, 0) == 0) by { reveal(vector_prefix); } }
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= raw@.len(),
            bytes == cap(vector_prefix(raw@, at as nat)),
            128 * at <= vector_prefix(raw@, at as nat) <= 700 * at,
        decreases raw@.len() - at,
    ))]
    while at < raw.len() {
        #[cfg(verus_keep_ghost)]
        proof! { reveal(vector_prefix); }
        bytes = bytes.saturating_add(binary_bytes(raw[at]));
        at += 1;
    }
    bytes
}
