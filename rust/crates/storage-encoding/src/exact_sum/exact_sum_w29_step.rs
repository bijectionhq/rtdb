//! How a decimal enters its six limbs, what sign and size a sum has, and which digits its text shows.
//!
//! `verification/verus/w29_c20_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The hexadecimal digits that a limb is written with. Only the first one loses its leading zeros.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures at == 0 ==> out == 1, at > 0 ==> out == 16,
))]
pub(crate) fn digit_width(at: usize) -> usize {
    if at == 0 { 1 } else { 16 }
}

/// Whether an addend is below zero, or nothing for zero, which changes no limb.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> unscaled == 0,
        out matches Some(negative) ==> negative == (unscaled < 0),
))]
pub(crate) fn addend_sign(unscaled: i128) -> Option<bool> {
    if unscaled == 0 { None } else { Some(unscaled < 0) }
}

/// A product of four limbs as the size of an addend of six. A size has no sign to extend.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out@[0] == product@[0], out@[1] == product@[1], out@[2] == product@[2], out@[3] == product@[3],
        out@[4] == 0, out@[5] == 0,
))]
pub(crate) fn widened(product: [u64; 4]) -> [u64; 6] {
    [product[0], product[1], product[2], product[3], 0, 0]
}

/// The sign with its size, or nothing where the size is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> zero,
        out matches Some(signed) ==> signed == (negative, size),
))]
pub(crate) fn signed_or_zero<S>(negative: bool, zero: bool, size: S) -> Option<(bool, S)> {
    if zero { None } else { Some((negative, size)) }
}

/// The zeros at the end of `digits` digits of which `kept` end in another digit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires kept <= digits,
    ensures out + kept == digits, out <= digits,
))]
pub(crate) fn zeros_after(digits: usize, kept: usize) -> usize {
    digits - kept
}

/// Whether the text of a decimal has a point. A whole number has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> fraction > 0,
))]
pub(crate) fn shows_point(fraction: usize) -> bool {
    fraction != 0
}
