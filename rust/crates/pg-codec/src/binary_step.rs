//! How PostgreSQL's binary `numeric` and `interval` map to stored values.
//!
//! `verification/verus/w26_c06_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The power of ten that turns the digits of a value into its unscaled coefficient.
pub open spec fn shift(count: int, weight: int, scale: int) -> int { (weight - count + 1) * 4 + scale }

/// The bytes of a payload: four header words and one word for each group.
pub open spec fn sized(groups: int) -> int { 8 + 2 * groups }

/// The groups of four digits that a scale takes after the decimal point.
pub open spec fn fraction(scale: int) -> int { if scale <= 0 { 0 } else { (scale + 3) / 4 } }

}

/// What a power of ten does to a coefficient.
pub(super) enum Rescale {
    /// Multiply by this power of ten.
    Raise(u32),
    /// The result has more digits than a value may have.
    Overflow,
    /// No digit is left.
    Vanish,
    /// Divide by this power of ten.
    Lower(u32),
}

/// How a coefficient lines up with groups of four digits.
pub(super) enum Leading {
    /// The lowest `low` digits are a group of their own, raised by `lift` places.
    Split { low: u32, lift: u32 },
    /// The coefficient is raised by this many places.
    Raise(u32),
    Whole,
}

/// Whether the message ends before the `count` digits that it names.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> count > 0 && count > remaining / 2,
))]
pub(super) fn digits_truncated(count: i16, remaining: usize) -> bool {
    count > 0 && count as usize > remaining / 2
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == shift(count as int, weight as int, scale as int),
))]
pub(super) fn exponent(count: i16, weight: i16, scale: i16) -> i32 {
    (weight as i32 - count as i32 + 1) * 4 + scale as i32
}

/// What `exponent` does to a coefficient of `digits` digits. A stored value has at most 64.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Overflow <==> exponent >= 0 && digits + exponent > 64,
        out is Vanish <==> exponent < 0 && -exponent >= digits,
        out matches Rescale::Raise(places) ==> places == exponent,
        out matches Rescale::Lower(places) ==> places == -exponent,
))]
pub(super) fn rescale(exponent: i32, digits: usize) -> Rescale {
    if exponent >= 0 {
        let places = exponent as u32;
        if digits > 64 || places as usize > 64 - digits { Rescale::Overflow } else { Rescale::Raise(places) }
    } else {
        let places = (-(exponent as i64)) as u32;
        if places as usize >= digits { Rescale::Vanish } else { Rescale::Lower(places) }
    }
}

/// The sign word of a value. Zero has that of a negative value.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if positive { 0i16 } else { 0x4000i16 },
))]
pub(super) fn sign_word(positive: bool) -> i16 {
    if positive { 0 } else { 0x4000 }
}

/// The groups after the decimal point, unless the scale is too large to round up.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(groups) ==> groups == fraction(scale as int),
        out is None <==> scale + 3 > i32::MAX,
))]
pub(super) fn fraction_groups(scale: i32) -> Option<i32> {
    if scale <= 0 {
        Some(0)
    } else if scale > i32::MAX - 3 {
        None
    } else {
        Some(((scale as u32 + 3) / 4) as i32)
    }
}

/// The groups of zeros that a negative scale puts behind the digits. Zero needs none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == if scale < 0 && !zero { (-scale) / 4 } else { 0 },
))]
pub(super) fn zero_groups(scale: i32, zero: bool) -> usize {
    if scale < 0 && !zero {
        let places = (-(scale as i64)) as u32;
        (places / 4) as usize
    } else {
        0
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Leading::Split { low, lift } ==> scale > 0 && low == scale % 4 && low + lift == 4,
        out matches Leading::Raise(places) ==> scale < 0 && places == (-scale) % 4,
        out is Whole <==> scale >= 0 && scale % 4 == 0,
))]
pub(super) fn leading(scale: i32) -> Leading {
    if scale < 0 {
        let places = (-(scale as i64)) as u32;
        Leading::Raise(places % 4)
    } else {
        let low = scale as u32 % 4;
        if low == 0 { Leading::Whole } else { Leading::Split { low, lift: 4 - low } }
    }
}

/// The groups of a payload and its bytes, unless a `usize` does not hold them.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(size) ==> size.0 == digits + zero_groups,
        out matches Some(size) ==> size.1 == sized(digits + zero_groups),
        out is None ==> sized(digits + zero_groups) > usize::MAX,
))]
pub(super) fn payload_size(digits: usize, zero_groups: usize) -> Option<(usize, usize)> {
    if digits > usize::MAX - zero_groups {
        return None;
    }
    let groups = digits + zero_groups;
    if groups > (usize::MAX - 8) / 2 { None } else { Some((groups, 8 + 2 * groups)) }
}

/// The header word that counts the groups.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(word) ==> word == groups,
        out is None <==> groups > i16::MAX,
))]
pub(super) fn count_word(groups: usize) -> Option<i16> {
    if groups > 32_767 { None } else { Some(groups as i16) }
}

/// The header word that places the first group: the power of 10000 that it counts.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(word) ==> word == groups - fraction_groups - 1,
        out is None <==> groups - fraction_groups - 1 < i16::MIN || groups - fraction_groups - 1 > i16::MAX,
))]
pub(super) fn weight_word(groups: i16, fraction_groups: i32) -> Option<i16> {
    let weight = groups as i64 - fraction_groups as i64 - 1;
    if weight < -32_768 || weight > 32_767 { None } else { Some(weight as i16) }
}

/// The header word for the digits shown after the decimal point.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out matches Some(word) ==> word == if scale < 0 { 0 } else { scale as int },
        out is None <==> scale > i16::MAX,
))]
pub(super) fn scale_word(scale: i32) -> Option<i16> {
    if scale < 0 {
        Some(0)
    } else if scale > 32_767 {
        None
    } else {
        Some(scale as i16)
    }
}

/// How many of the `remaining` zero bytes the next write of at most `most` bytes takes.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <= remaining,
        out <= most,
        out == remaining || out == most,
))]
pub(super) fn zero_chunk(remaining: usize, most: usize) -> usize {
    if remaining < most { remaining } else { most }
}

/// Whether an interval has months alone, and so is one of years and months.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> days == 0 && nanoseconds == 0,
))]
pub(super) fn has_months_alone(days: i32, nanoseconds: i64) -> bool {
    days == 0 && nanoseconds == 0
}
