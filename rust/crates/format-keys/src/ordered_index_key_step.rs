//! Family agreement and the numeric fields of ordered SQL keys.
//! Access claims carry a raw signed scale. Sort keys bias it to preserve signed order.

#![allow(unexpected_cfgs)]

use super::family::Family;
use rtdb_value::float_bits;
#[cfg(verus_keep_ghost)]
use {
    super::family::{canonical, reading, reads_back, written},
    rtdb_scalar::decimal_order::{ten_to, ten_to_monotone},
    vstd::prelude::*,
};

#[cfg(verus_keep_ghost)]
verus! {

/// A claim names precisely the family that writes it, including decimal precision and scale.
pub(super) proof fn read_family(bytes: (u8, u8, u8), family: Family)
    ensures
        reading(bytes) == Some(family) <==> bytes == written(family),
        reading(bytes) is Some <==> bytes.0 == 8 || (bytes.0 < 8 && bytes.1 == 0 && bytes.2 == 0),
{
    canonical(bytes);
    reads_back(family);
}

pub(super) proof fn family_code(left: Family, right: Family)
    ensures written(left) == written(right) <==> left == right,
{
    reads_back(left);
    reads_back(right);
}

pub open spec fn biased(scale: i8) -> u8 { (scale as u8) ^ 0x80u8 }

pub(super) proof fn scale_in_order(a: i8, b: i8)
    ensures
        (biased(a) < biased(b)) == (a < b),
        (biased(a) == biased(b)) == (a == b),
{
    assert((((a as u8) ^ 0x80u8) < ((b as u8) ^ 0x80u8)) == (a < b)) by (bit_vector);
    assert((((a as u8) ^ 0x80u8) == ((b as u8) ^ 0x80u8)) == (a == b)) by (bit_vector);
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == written(family)))]
fn parts(family: Family) -> (u8, u8, u8) {
    let bytes = family.code();
    (bytes[0], bytes[1], bytes[2])
}

/// Each non-null leg must belong to the same comparison family.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (prior is None || prior == Some(next))))]
pub(super) fn agrees(prior: Option<Family>, next: Family) -> bool {
    match prior {
        None => true,
        Some(first) => {
            #[cfg(verus_keep_ghost)]
            proof! { family_code(first, next); }
            let (a, p, s) = parts(first);
            let (b, q, t) = parts(next);
            a == b && p == q && s == t
        },
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (1 <= precision <= 38)))]
fn valid_precision(precision: u8) -> bool {
    precision > 0 && precision <= 38
}

/// Precision bounds the magnitude strictly. Comparing both signed endpoints also covers `i128::MIN`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (1 <= precision <= 38 && -ten_to(precision as nat) < coefficient < ten_to(precision as nat)),
))]
pub(super) fn fits_precision(precision: u8, coefficient: i128) -> bool {
    if !valid_precision(precision) { return false; }
    let mut limit = 1i128;
    let mut digits = 0u8;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant 1 <= precision <= 38, digits <= precision, limit > 0, limit == ten_to(digits as nat),
        decreases precision - digits,
    ))]
    while digits < precision {
        #[cfg(verus_keep_ghost)]
        proof! {
            ten_to_monotone((digits + 1) as nat, 38);
            assert(ten_to(38) == 100000000000000000000000000000000000000int) by (compute_only);
            assert(ten_to((digits + 1) as nat) == 10 * ten_to(digits as nat));
        }
        limit *= 10;
        digits += 1;
    }
    -limit < coefficient && coefficient < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == biased(scale)))]
pub(super) fn encode_scale(scale: i8) -> u8 { (scale as u8) ^ 0x80 }

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (byte ^ 0x80u8) as i8, biased(out) == byte,
))]
pub(super) fn decode_scale(byte: u8) -> i8 {
    #[cfg(verus_keep_ghost)]
    proof! { assert(((((byte ^ 0x80u8) as i8) as u8) ^ 0x80u8) == byte) by (bit_vector); }
    (byte ^ 0x80) as i8
}

/// A non-float needs no float check. The two zeros and the NaN key cannot bound a SQL range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (word != Some(u64::MAX) && word != Some(0x8000_0000_0000_0000u64) && word != Some(0x7fff_ffff_ffff_ffffu64)),
))]
pub(super) fn range_bound(word: Option<u64>) -> bool {
    match word { None => true, Some(key) => float_bits::bounds_a_range(key) }
}

/// Use the same binary64 word and NaN predicate as the SQL order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> float_bits::magnitude_of(bits) > 0 && !float_bits::not_number(bits),
    out matches Some(key) ==> key == float_bits::word_of(bits),
))]
pub(super) fn number_atom(bits: u64) -> Option<u64> {
    #[cfg(verus_keep_ghost)]
    proof! { float_bits::arithmetic(bits); }
    if bits == 0 || bits == 0x8000_0000_0000_0000 || float_bits::is_nan(bits) { return None; }
    Some(float_bits::key(bits))
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if prior is None || prior == Some(next) { Some(next) } else { None },
))]
pub(super) fn merge_family(prior: Option<Family>, next: Family) -> Option<Family> {
    if agrees(prior, next) { Some(next) } else { None }
}
