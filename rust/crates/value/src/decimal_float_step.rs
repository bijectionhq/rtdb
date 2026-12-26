//! Decimal scaling and IEEE 754 boundaries before the single rounding operation.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn magnitude(scale: i32) -> int {
    if scale < 0 { -(scale as int) } else { scale as int }
}

pub open spec fn too_small(power: u32, bits: u64) -> bool {
    3 * power > bits + 1075
}

pub open spec fn signed_limit(negative: bool, infinite: bool) -> int {
    (if negative { 9223372036854775808int } else { 0int })
        + (if infinite { 9218868437227405312int } else { 0int })
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == -(scale as int),
))]
pub(crate) fn exponent(scale: i32) -> i64 {
    -(scale as i64)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == magnitude(scale),
))]
pub(crate) fn power(scale: i32) -> u32 {
    if scale < 0 { exponent(scale) as u32 } else { scale as u32 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scale < -308),
))]
pub(crate) fn overflows(scale: i32) -> bool {
    scale < -308
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (scale <= 0),
))]
pub(crate) fn integer_scale(scale: i32) -> bool {
    scale <= 0
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> too_small(power, bits),
))]
pub(crate) fn underflows(power: u32, bits: u64) -> bool {
    (power as u64) * 3 > 1075 && (power as u64) * 3 - 1075 > bits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed_limit(negative, false),
))]
pub(crate) fn sign_bit(negative: bool) -> u64 {
    if negative { 0x8000_0000_0000_0000 } else { 0 }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == signed_limit(negative, true),
))]
pub(crate) fn infinity_bits(negative: bool) -> u64 {
    sign_bit(negative) + 0x7ff0_0000_0000_0000
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out as int == scale as int,
))]
pub(crate) fn decimal_scale(scale: u8) -> i32 {
    scale as i32
}
