//! Admission of a stored Decimal128 scale and signed coefficient.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
pub open spec fn shape(precision: u8, declared: u8, stored: i32, maximum: u8) -> bool {
    0 < precision <= maximum && declared <= precision && stored == declared
}

pub open spec fn within(value: i128, limit: i128) -> bool {
    -(limit as int) < value < limit
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> 0 <= stored <= u8::MAX,
        out matches Some(scale) ==> scale == stored,
))]
pub(crate) fn scale_byte(stored: i32) -> Option<u8> {
    if stored < 0 || stored > u8::MAX as i32 { None } else { Some(stored as u8) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (0 < precision <= maximum),
))]
pub(crate) fn precision_fits(precision: u8, maximum: u8) -> bool {
    precision != 0 && precision <= maximum
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (declared <= precision),
))]
pub(crate) fn places_fit(declared: u8, precision: u8) -> bool {
    declared <= precision
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (stored == declared),
))]
pub(crate) fn scale_matches(stored: i32, declared: u8) -> bool {
    match scale_byte(stored) {
        Some(scale) => scale == declared,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out is Some <==> shape(precision, declared, stored, maximum),
        out matches Some(exponent) ==> exponent == precision,
))]
pub(crate) fn decimal_exponent(precision: u8, declared: u8, stored: i32, maximum: u8) -> Option<u32> {
    if precision_fits(precision, maximum) && places_fit(declared, precision) && scale_matches(stored, declared) {
        Some(precision as u32)
    } else {
        None
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires limit > 0,
    ensures out == (-(limit as int) < value),
))]
pub(crate) fn above_minimum(value: i128, limit: i128) -> bool {
    value > -limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == (value < limit),
))]
pub(crate) fn below_limit(value: i128, limit: i128) -> bool {
    value < limit
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == within(value, limit),
))]
pub(crate) fn coefficient_fits(value: i128, limit: i128) -> bool {
    limit > 0 && above_minimum(value, limit) && below_limit(value, limit)
}
