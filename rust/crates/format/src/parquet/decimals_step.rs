//! Parquet declaration, precision bounds and sign extension of visible coefficients.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn precision_fits_rule(precision: u8, least: u8, digits: u8) -> bool {
    least <= precision <= digits
}

pub open spec fn scale_fits_rule(precision: u8, scale: i8) -> bool {
    0 <= scale <= precision
}

pub open spec fn binary_width_rule(precision_ok: bool, scale_ok: bool, annotated: bool, width: i32) -> Option<i32> {
    if precision_ok && scale_ok && !annotated { None } else { Some(width) }
}

pub open spec fn small_width_rule(precision: u8) -> Option<usize> {
    if 2 <= precision <= 9 { Some(4) } else if precision <= 18 { Some(8) } else { None }
}

pub open spec fn holds_digits_rule(bytes: usize, precision: u8) -> bool {
    (8 * bytes - 1) * 30103 / 100000 >= precision
}

pub open spec fn visible_rule(hidden: Option<bool>) -> bool {
    hidden != Some(true)
}

pub open spec fn needs_check_rule(width: usize, native: usize) -> bool {
    width < native
}

pub open spec fn extension_rule(last: Option<u8>) -> u8 {
    match last { Some(byte) => if byte >= 128 { 255 } else { 0 }, None => 0 }
}

pub open spec fn discards_value_rule(byte: u8, sign: u8) -> bool {
    (byte != sign)
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == precision_fits_rule(precision, least, digits),
))]
pub(crate) fn precision_fits(precision: u8, least: u8, digits: u8) -> bool {
    least <= precision && precision <= digits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == scale_fits_rule(precision, scale),
))]
pub(crate) fn scale_fits(precision: u8, scale: i8) -> bool {
    scale >= 0 && (scale as u8) <= precision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == binary_width_rule(precision_ok, scale_ok, annotated, width),
))]
pub(crate) fn binary_width(precision_ok: bool, scale_ok: bool, annotated: bool, width: i32) -> Option<i32> {
    if annotated || !precision_ok || !scale_ok { Some(width) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == small_width_rule(precision),
))]
pub(crate) fn small_width(precision: u8) -> Option<usize> {
    if precision >= 2 && precision <= 9 { Some(4) } else if precision <= 18 { Some(8) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 9 <= bytes < 32,
    ensures out == holds_digits_rule(bytes, precision),
))]
pub(crate) fn holds_digits(bytes: usize, precision: u8) -> bool {
    (8 * bytes - 1) * 30_103 / 100_000 >= precision as usize
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == visible_rule(hidden),
))]
pub(crate) fn visible(hidden: Option<bool>) -> bool {
    match hidden { Some(null) => !null, None => true }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == needs_check_rule(width, native),
))]
pub(crate) fn needs_check(width: usize, native: usize) -> bool {
    native > width
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == extension_rule(last),
))]
pub(crate) fn extension(last: Option<u8>) -> u8 {
    match last { None => 0, Some(byte) => if byte < 128 { 0 } else { 255 } }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == discards_value_rule(byte, sign),
))]
pub(crate) fn discards_value(byte: u8, sign: u8) -> bool {
    byte != sign
}
