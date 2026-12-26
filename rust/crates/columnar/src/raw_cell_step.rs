//! Row visibility, coefficient slicing and signed interpretation of unsigned Arrow cells.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn visible(value: bool, validity: Option<bool>) -> Option<bool> {
    if validity == Some(false) { None } else { Some(value) }
}

pub open spec fn signed_value(value: int, sign: int) -> int {
    if value < sign { value } else { value - 2 * sign }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> row < len,
))]
pub(crate) fn row_exists(row: usize, len: usize) -> bool {
    row < len
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible(value, validity),
))]
pub(crate) fn boolean_value(value: bool, validity: Option<bool>) -> Option<bool> {
    match validity { Some(false) => None, _ => Some(value) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <= capacity,
        out as int == if width <= capacity { capacity - width } else { 0int },
))]
pub(crate) fn digits_start(capacity: usize, width: usize) -> usize {
    if width > capacity { 0 } else { capacity - width }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 1 <= sign <= 9223372036854775808, (value as int) < 2 * sign,
    ensures out as int == signed_value(value as int, sign as int),
))]
pub(crate) fn decode_signed(value: u64, sign: i128) -> i64 {
    let wide = value as i128;
    if wide >= sign { (wide - 2 * sign) as i64 } else { wide as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == signed_value(value as int, 128),
))]
pub(crate) fn signed_byte(value: u8) -> i64 {
    decode_signed(value as u64, 128)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == signed_value(value as int, 32768),
))]
pub(crate) fn signed_short(value: u16) -> i64 {
    decode_signed(value as u64, 32768)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == signed_value(value as int, 2147483648),
))]
pub(crate) fn signed_word(value: u32) -> i64 {
    decode_signed(value as u64, 2147483648)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == signed_value(value as int, 9223372036854775808),
))]
pub(crate) fn signed_long(value: u64) -> i64 {
    decode_signed(value, 9223372036854775808)
}
