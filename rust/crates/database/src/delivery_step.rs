//! Signed decimal fields and framing of a relay witness.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn decimal(value: i64, digit: u8, negative: bool) -> int {
    value as int * 10 + (if negative { -(digit as int) } else { digit as int })
}

pub open spec fn representable(value: int) -> bool {
    i64::MIN <= value <= i64::MAX
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> byte == 47,
))]
pub(crate) fn separator(byte: u8) -> bool {
    byte == 47
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if first == 45 { Some(true) } else if first == 43 { Some(false) } else { None },
))]
pub(crate) fn sign(first: u8) -> Option<bool> {
    match first {
        45 => Some(true),
        43 => Some(false),
        _ => None,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 48 <= byte <= 57 { Some((byte - 48) as u8) } else { None },
))]
pub(crate) fn digit(byte: u8) -> Option<u8> {
    if byte >= 48 && byte <= 57 { Some(byte - 48) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires digit <= 9,
    ensures out == decimal(value, digit, negative),
))]
pub(crate) fn extend(value: i64, digit: u8, negative: bool) -> i128 {
    let base = (value as i128) * 10;
    if negative { base - digit as i128 } else { base + digit as i128 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> representable(value as int),
))]
pub(crate) fn in_range(value: i128) -> bool {
    value >= i64::MIN as i128 && value <= i64::MAX as i128
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if 48 <= byte <= 57 {
        let next = decimal(value, (byte - 48) as u8, negative);
        if representable(next) { Some(next as i64) } else { None }
    } else { None },
))]
pub(crate) fn append_digit(value: i64, byte: u8, negative: bool) -> Option<i64> {
    let d = match digit(byte) {
        Some(d) => d,
        None => return None,
    };
    let next = extend(value, d, negative);
    if in_range(next) { Some(next as i64) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if first == 45 { (true, 1usize) } else if first == 43 { (false, 1usize) } else { (false, 0usize) },
))]
pub(crate) fn field_start(first: u8) -> (bool, usize) {
    match sign(first) {
        Some(negative) => (negative, 1),
        None => (false, 0),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> start < length,
))]
pub(crate) fn has_digits(length: usize, start: usize) -> bool {
    length > start
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if extra { None } else { Some((floor, ceiling, deadline)) },
))]
pub(crate) fn complete_header(floor: i64, ceiling: i64, deadline: i64, extra: bool) -> Option<(i64, i64, i64)> {
    if extra { None } else { Some((floor, ceiling, deadline)) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !applies,
))]
pub(crate) fn clock_changed(applies: bool) -> bool {
    !applies
}
