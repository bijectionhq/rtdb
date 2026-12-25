//! The digits that a decimal column may have.
//!
//! `verification/verus/stored_column_types` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A Decimal128 coefficient can hold every signed coefficient of this precision.
pub const MAX_DECIMAL_PRECISION: u8 = 38;

/// A precision and a scale that a decimal column may have: 1 to 38 digits, and no more after the point than there are.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> 1 <= precision <= MAX_DECIMAL_PRECISION && scale <= precision,
    out matches Some((digits, places)) ==> digits as u32 == precision && places as u32 == scale,
))]
pub fn decimal_digits(precision: u32, scale: u32) -> Option<(u8, u8)> {
    if precision == 0 || precision > MAX_DECIMAL_PRECISION as u32 || scale > precision {
        return None;
    }
    Some((precision as u8, scale as u8))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_decimal_has_1_to_38_digits_and_no_more_places() {
        assert_eq!([decimal_digits(1, 0), decimal_digits(38, 38), decimal_digits(12, 2)], [Some((1, 0)), Some((38, 38)), Some((12, 2))]);
        for (precision, scale) in [(0, 0), (39, 0), (2, 3), (256 + 5, 1), (38, 256)] {
            assert_eq!(decimal_digits(precision, scale), None);
        }
    }
}
