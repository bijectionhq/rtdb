//! Digit recognition, coefficient transitions and Java decimal layout.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) struct Coefficient {
    pub(crate) point: bool,
    pub(crate) digits: bool,
    pub(crate) fraction: i64,
}

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn digit(code: int, zero: int) -> bool {
    zero <= code < zero + 10
}

pub open spec fn exponent(length: int, scale: int) -> int {
    length - 1 - scale
}

pub open spec fn ordinary(scale: int, power: int) -> bool {
    scale >= 0 && power >= -6
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> digit(code as int, zero as int),
        out matches Some(d) ==> d + zero == code && d < 10,
))]
pub(crate) fn digit_at(code: u32, zero: u32) -> Option<u8> {
    if code >= zero && code - zero < 10 { Some((code - zero) as u8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 65 <= code <= 70 { Some((code - 55) as u8) }
        else if 97 <= code <= 102 { Some((code - 87) as u8) }
        else if 65313 <= code <= 65318 { Some((code - 65303) as u8) }
        else if 65345 <= code <= 65350 { Some((code - 65335) as u8) }
        else { None },
))]
pub(crate) fn hex_letter(code: u32) -> Option<u8> {
    if code >= 65 && code <= 70 { Some((code - 55) as u8) }
    else if code >= 97 && code <= 102 { Some((code - 87) as u8) }
    else if code >= 65313 && code <= 65318 { Some((code - 65303) as u8) }
    else if code >= 65345 && code <= 65350 { Some((code - 65335) as u8) }
    else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if digit(byte as int, 48) {
            if state.point && state.fraction == i64::MAX { None }
            else { Some(Coefficient { point: state.point, digits: true,
                fraction: (state.fraction + if state.point { 1int } else { 0int }) as i64 }) }
        } else if byte == 46 && !state.point {
            Some(Coefficient { point: true, digits: state.digits, fraction: state.fraction })
        } else { None },
))]
pub(crate) fn consume(state: Coefficient, byte: u8) -> Option<Coefficient> {
    if byte >= 48 && byte <= 57 {
        let mut fraction = state.fraction;
        if state.point {
            if fraction == i64::MAX { return None; }
            fraction += 1;
        }
        Some(Coefficient { point: state.point, digits: true, fraction })
    } else if byte == 46 && !state.point {
        Some(Coefficient { point: true, digits: state.digits, fraction: state.fraction })
    } else { None }
}

#[allow(clippy::indexing_slicing, reason = "The loop guard bounds the digit index.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (forall|j: int| 0 <= j < digits@.len() ==> #[trigger] digit(digits@[j] as int, 48)),
))]
pub(crate) fn numeric(digits: &[u8]) -> bool {
    let mut i = 0usize;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            i <= digits@.len(),
            forall|j: int| 0 <= j < i ==> #[trigger] digit(digits@[j] as int, 48),
        decreases digits@.len() - i,
    ))]
    while i < digits.len() {
        let byte = digits[i];
        if byte < 48 || byte > 57 {
            #[cfg(verus_keep_ghost)]
            proof! { assert(!digit(digits@[i as int] as int, 48)); }
            return false;
        }
        i += 1;
    }
    true
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 0 && numeric && significant <= 10),
))]
pub(crate) fn valid_exponent(length: usize, numeric: bool, significant: usize) -> bool {
    length != 0 && numeric && significant <= 10
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> i32::MIN <= fraction - power <= i32::MAX,
        out matches Some(value) ==> value == fraction - power,
))]
pub(crate) fn scale(fraction: i64, power: i64) -> Option<i32> {
    let value = fraction as i128 - power as i128;
    if value < i32::MIN as i128 || value > i32::MAX as i128 { None } else { Some(value as i32) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == exponent(length as int, scale as int),
))]
pub(crate) fn adjusted(length: usize, scale: i32) -> i128 {
    length as i128 - 1 - scale as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> ordinary(scale as int, adjusted as int),
))]
pub(crate) fn plain(scale: i32, adjusted: i128) -> bool {
    scale >= 0 && adjusted >= -6
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Layout {
    Integer,
    Split(usize),
    Leading(u8),
    Scientific(i128),
}

/// A point inside the digits leaves a fractional part.
/// Otherwise at most five zeroes separate the point from the first digit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match out {
    Layout::Integer => scale == 0,
    Layout::Split(at) => scale > 0 && at + scale == length && 0 < at < length,
    Layout::Leading(zeros) => scale > 0 && length + zeros == scale && zeros <= 5,
    Layout::Scientific(power) => scale != 0 && power == exponent(length as int, scale as int)
        && !ordinary(scale as int, power as int),
}))]
pub(crate) fn layout(length: usize, scale: i32) -> Layout {
    if scale == 0 { return Layout::Integer; }
    let power = adjusted(length, scale);
    if !plain(scale, power) { return Layout::Scientific(power); }
    let point = power + 1;
    if point > 0 { Layout::Split(point as usize) } else { Layout::Leading((-point) as u8) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> adjusted >= 0,
))]
pub(crate) fn plus_sign(adjusted: i128) -> bool {
    adjusted >= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> bytes == bits / 8,
))]
pub(crate) fn fits_width(bytes: usize, bits: u16) -> bool {
    bytes == (bits / 8) as usize
}
