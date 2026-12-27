//! Stored decimal shape and struct field retention rules shared by [`super::stored`] and [`super::stored_type`].

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Every stored typed decimal uses the maximum 128-bit precision so values and declared types agree.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const DECIMAL_PRECISION: i32 = 38;
/// Every stored typed decimal is stored in 128 bits.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub(super) const DECIMAL_BIT_WIDTH: u16 = 128;

/// The `(precision, scale, bit_width)` shared by every stored decimal cell and its declared stored type.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == 38,
    out.1 == scale as i32,
    out.2 == 128,
))]
pub(super) fn decimal_shape(scale: u8) -> (i32, i32, u16) {
    (DECIMAL_PRECISION, scale as i32, DECIMAL_BIT_WIDTH)
}

/// Whether a struct field value is written into a stored struct cell: null fields are omitted.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !is_null))]
pub(super) fn keep_struct_field(is_null: bool) -> bool { !is_null }

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;
    use rtdb_typed_model::model::MAX_DECIMAL_PRECISION;

    #[test]
    fn decimal_shape_uses_max_128_bit_precision_and_keeps_non_null_fields() {
        assert_eq!(DECIMAL_PRECISION, i32::from(MAX_DECIMAL_PRECISION));
        assert_eq!(decimal_shape(6), (38, 6, 128));
        assert!(keep_struct_field(false) && !keep_struct_field(true));
    }
}
