//! How the exact sums name their sign, their digits and their scale.
//!
//! `verification/verus/w20_c09_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the text of a sum that is no real number says.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum SpecialText {
    Nan,
    Infinite,
    NegativeInfinite,
}

#[cfg(verus_keep_ghost)]
verus! {
/// The highest limb of a number of two's complement says that it is below zero.
pub open spec fn below_zero(top: u64) -> bool { top >= 0x8000_0000_0000_0000 }

pub open spec fn joined(held: u64, more: u64) -> int {
    if held + more > u64::MAX { u64::MAX as int } else { held + more }
}

pub open spec fn all_zero(limbs: Seq<u64>) -> bool {
    forall|k: int| 0 <= k < limbs.len() ==> #[trigger] limbs[k] == 0
}

/// The zeros at the end of a number that its fraction of 38 digits can lose.
pub open spec fn lost_zeros(trailing: usize) -> int { if trailing < 38 { trailing as int } else { 38 } }
}

/// The text of a sum that is no real number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        nan <==> out is Nan,
        !nan && positive <==> out is Infinite,
        !nan && !positive <==> out is NegativeInfinite,
))]
pub(crate) fn special_text(nan: bool, positive: bool) -> SpecialText {
    if nan { SpecialText::Nan } else if positive { SpecialText::Infinite } else { SpecialText::NegativeInfinite }
}

/// The exponent of a digit at the bit `low` of a number whose lowest bit weighs `2^-unit`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == low - unit,
))]
pub(crate) fn exponent_of(low: u32, unit: u32) -> i64 {
    low as i64 - unit as i64
}

/// Whether a number of two's complement with the highest limb `top` is below zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> below_zero(top),
))]
pub(crate) fn is_negative(top: u64) -> bool {
    top >= 0x8000_0000_0000_0000
}

/// The contributors of two sums. The count stops at the most that it holds.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == joined(held, more), out >= held,
))]
pub(crate) fn contributors_of(held: u64, more: u64) -> u64 {
    if more > u64::MAX - held { u64::MAX } else { held + more }
}

/// A weight can retract only existing contributors and cannot exceed the count width.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> scale <= 38 && 0 <= held + delta <= u64::MAX,
        out matches Some(count) ==> count == held + delta,
))]
pub(crate) fn changed_count(held: u64, scale: u8, delta: i64) -> Option<u64> {
    let count = held as i128 + delta as i128;
    if scale > 38 || count < 0 || count > u64::MAX as i128 { None } else { Some(count as u64) }
}

/// Negating a negative addend for a retraction makes it positive again.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (negative && delta >= 0 || !negative && delta < 0),
))]
pub(crate) fn weighted_negative(negative: bool, delta: i64) -> bool {
    negative != (delta < 0)
}

/// Two's-complement addition overflows exactly when two equal signs give the opposite sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (below_zero(before) != below_zero(term) || below_zero(after) == below_zero(before)),
))]
pub(crate) fn sum_fits(before: u64, term: u64, after: u64) -> bool {
    let negative = is_negative(before);
    !(negative == is_negative(term) && negative != is_negative(after))
}

/// The digits by which a decimal of `scale` moves to the fixed scale 38.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires scale <= 38,
    ensures out + scale == 38,
))]
pub(crate) fn scale_gap(scale: u8) -> u32 {
    38 - scale as u32
}

/// Whether the two high limbs only repeat the sign of the limb below them, so that the low 128 bits hold the number.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        below_zero(high) ==> (out <==> third == u64::MAX && fourth == u64::MAX),
        !below_zero(high) ==> (out <==> third == 0 && fourth == 0),
))]
pub(crate) fn fits_low_half(high: u64, third: u64, fourth: u64) -> bool {
    let sign = if high >= 0x8000_0000_0000_0000 { u64::MAX } else { 0 };
    third == sign && fourth == sign
}

/// The low two limbs hold the integer's bits. Both upper limbs repeat its sign.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out@[0] == value as u64,
    out@[1] == ((value as u128) >> 64u128) as u64,
    out@[2] == if value < 0 { u64::MAX } else { 0u64 },
    out@[3] == out@[2],
    below_zero(out@[1]) == (value < 0),
))]
pub(crate) fn wide_integer(value: i128) -> [u64; 4] {
    let high = ((value as u128) >> 64) as u64;
    let sign = if value < 0 { u64::MAX } else { 0 };
    #[cfg(verus_keep_ghost)]
    proof! {
        assert(((((value as u128) >> 64u128) as u64) >= 0x8000_0000_0000_0000u64)
            == (value < 0i128)) by (bit_vector);
    }
    [value as u64, high, sign, sign]
}

/// Read a coefficient only when its two upper limbs are the sign extension of the low half.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (if below_zero(limbs@[1]) {
        limbs@[2] == u64::MAX && limbs@[3] == u64::MAX
    } else {
        limbs@[2] == 0 && limbs@[3] == 0
    }),
    out matches Some(value) ==> value == (((limbs@[1] as u128) << 64u128) | limbs@[0] as u128) as i128,
))]
pub(crate) fn read_integer(limbs: [u64; 4]) -> Option<i128> {
    let (low, high, third, fourth) = (limbs[0], limbs[1], limbs[2], limbs[3]);
    if !fits_low_half(high, third, fourth) { return None; }
    Some(((u128::from(high) << 64) | u128::from(low)) as i128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (contributors == 0)))]
pub(crate) fn no_contributors(contributors: u64) -> bool { contributors == 0 }

/// Whether a size of six limbs is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> all_zero(limbs@),
))]
pub(crate) fn is_zero(limbs: &[u64; 6]) -> bool {
    let mut i: usize = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= 6,
            limbs@.len() == 6,
            forall|k: int| 0 <= k < i ==> #[trigger] limbs@[k] == 0,
        decreases 6 - i,
    ))]
    while i < 6 {
        if limbs[i] != 0 {
            return false;
        }
        i += 1;
    }
    true
}

/// The digits before the point of a number of `digits` digits, `scale` of them behind it. None where there is none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> digits <= scale,
        out matches Some(whole) ==> whole > 0 && whole + scale == digits,
))]
pub(crate) fn whole_digits(digits: usize, scale: usize) -> Option<usize> {
    if digits > scale { Some(digits - scale) } else { None }
}

/// The digits that stay without the zeros at the end of the fraction, and the scale that is left. None where more than 38 stay.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires trailing <= digits,
    ensures
        out is None <==> digits - lost_zeros(trailing) > 38,
        out matches Some(kept) ==> kept.0 + lost_zeros(trailing) == digits && kept.1 + lost_zeros(trailing) == 38,
))]
pub(crate) fn narrowed_digits(digits: usize, trailing: usize) -> Option<(usize, u8)> {
    let lost = if trailing < 38 { trailing } else { 38 };
    if digits - lost > 38 { None } else { Some((digits - lost, 38 - lost as u8)) }
}

/// The signed number of a size, or nothing where 127 bits do not hold it.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> size > i128::MAX,
        out matches Some(number) ==> number == if negative { -(size as int) } else { size as int },
))]
pub(crate) fn signed_number(negative: bool, size: u128) -> Option<i128> {
    if size > i128::MAX as u128 { None } else if negative { Some(0 - size as i128) } else { Some(size as i128) }
}
