//! The digits and places that a decimal of 128 bits may have, and the scale that two of them share.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn precision_valid_rule(precision: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound
}

pub open spec fn decimal_fits_rule(scale: u8, bound: u8, fits: bool) -> bool {
    scale <= bound && fits
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> precision_valid_rule(precision, bound),
))]
pub(crate) fn precision_valid(precision: u8, bound: u8) -> bool {
    precision > 0 && precision <= bound
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> decimal_fits_rule(scale, bound, fits),
))]
pub(crate) fn decimal_fits(scale: u8, bound: u8, fits: bool) -> bool {
    scale <= bound && fits
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= left, out >= right, out == left || out == right,
))]
pub(crate) fn common_scale(left: u8, right: u8) -> u8 {
    if left > right { left } else { right }
}
