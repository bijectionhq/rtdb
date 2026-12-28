//! The precision and the scale that Arrow's type can carry of a decimal's own.
//!
//! A decimal of RTDB has both as `i32`. Arrow holds a `u8` and an `i8`, so what does not fit there is written as 1 and stands
//! in the metadata of the field. `verification/verus/scalar_table` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn carried(value: int, least: int, most: int) -> int {
    if least <= value <= most { value } else { 1 }
}

}

/// Physical Arrow precision used with an independently retained full-precision field annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == carried(precision as int, 0, 255)))]
pub fn decimal_storage_precision(precision: i32) -> u8 {
    if 0 <= precision && precision <= 255 { precision as u8 } else { 1 }
}

/// Physical Arrow scale used with an independently retained full-scale field annotation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == carried(scale as int, -128, 127)))]
pub fn decimal_storage_scale(scale: i32) -> i8 {
    if -128 <= scale && scale <= 127 { scale as i8 } else { 1 }
}

/// Logical decimal metadata; signed precision and scale do not constrain the physical coefficient until an ordinary write.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct DecimalParameters { pub precision: i32, pub scale: i32, pub bit_width: u16 }
