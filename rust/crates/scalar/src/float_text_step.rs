//! Decimal digit selection and Java notation boundaries.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn fixed(e: int) -> bool {
    -3 <= e < 7
}

pub open spec fn power_of(dot: int, leading: int, power: int) -> int {
    power + dot - leading - 1
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (negative && !nan),
))]
pub(crate) fn minus(negative: bool, nan: bool) -> bool {
    negative && !nan
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> byte != 46,
))]
pub(crate) fn digit(byte: u8) -> bool {
    byte != b'.'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length == 0 && byte == 48),
))]
pub(crate) fn leading_zero(length: usize, byte: u8) -> bool {
    length == 0 && byte == b'0'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (length > 1 && last == 48),
))]
pub(crate) fn trim_zero(length: usize, last: u8) -> bool {
    length > 1 && last == b'0'
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= dot <= 64, 0 <= leading <= 64, -400 <= power <= 400,
    ensures out == power_of(dot as int, leading as int, power as int),
))]
pub(crate) fn exponent(dot: i32, leading: i32, power: i32) -> i32 {
    dot - leading - 1 + power
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> fixed(e as int),
        out matches Some(place) ==> place == e + 1,
))]
pub(crate) fn fixed_place(e: i32) -> Option<i32> {
    if e >= -3 && e < 7 { Some(e + 1) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires -2 <= place <= 7,
    ensures out is Some <==> place <= 0,
        out matches Some(n) ==> n == -place,
))]
pub(crate) fn leading_padding(place: i32) -> Option<usize> {
    if place <= 0 { Some((-place) as usize) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> place >= length,
        out matches Some(n) ==> n == place - length,
))]
pub(crate) fn trailing_padding(place: usize, length: usize) -> Option<usize> {
    if place >= length { Some(place - length) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> length == 1,
))]
pub(crate) fn round_scientific(length: usize) -> bool {
    length == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.0 <==> (byte != 46 && (length != 0 || byte != 48)),
        out.1 <==> (length == 0 && byte == 48),
))]
pub(crate) fn digit_action(length: usize, byte: u8) -> (bool, bool) {
    let zero = leading_zero(length, byte);
    (digit(byte) && !zero, zero)
}
