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

// lean-link: column_cell = RTDB.Read.ValueColumns.signedCell
pub open spec fn decode_signed_spec(value: int, sign: int) -> int {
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
    ensures out as int == decode_signed_spec(value as int, sign as int),
        -sign <= out < sign,
        (if out < 0 { out + 2 * sign } else { out as int }) == value,
))]
pub(crate) fn decode_signed(value: u64, sign: i128) -> i64 {
    let wide = value as i128;
    if wide >= sign { (wide - 2 * sign) as i64 } else { wide as i64 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == decode_signed_spec(value as int, 128),
        out < 0 <==> value >= 128,
))]
pub(crate) fn signed_byte(value: u8) -> i8 {
    decode_signed(value as u64, 128) as i8
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == decode_signed_spec(value as int, 32768),
        out < 0 <==> value >= 32768,
))]
pub(crate) fn signed_short(value: u16) -> i16 {
    decode_signed(value as u64, 32768) as i16
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == decode_signed_spec(value as int, 2147483648),
        out < 0 <==> value >= 2147483648,
))]
pub(crate) fn signed_word(value: u32) -> i32 {
    decode_signed(value as u64, 2147483648) as i32
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == decode_signed_spec(value as int, 9223372036854775808),
        out < 0 <==> value >= 9223372036854775808,
))]
pub(crate) fn signed_long(value: u64) -> i64 {
    decode_signed(value, 9223372036854775808)
}
