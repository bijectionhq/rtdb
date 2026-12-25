//! The one form of a number that is written at many scales.
//!
//! An index that files values by their form finds every one that ties with what it is asked for. The Verus area is
//! `filter_shape`.

#![allow(unexpected_cfgs)]

use rtdb_value::decimal_order::reduced;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use super::{alike::number, value_order::order};
use crate::model::Value;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_value::decimal_order::{reduced_form, ten_to};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use std::cmp::Ordering;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

/// A decimal stands for itself only where no integer of 64 bits and no shorter decimal is the same number.
pub open spec fn is_form(value: Value) -> bool {
    match value {
        Value::Decimal { scale, unscaled } =>
            reduced_form(unscaled as int, scale as int) && !(scale == 0 && i64::MIN <= unscaled && unscaled <= i64::MAX),
        _ => true,
    }
}

}

/// The one form of an exact number: an integer where the value is one that `Int64` holds, and otherwise the decimal
/// with no trailing zero. Two exact numbers have the same form exactly where [`super::compare_values`] ties them. Every
/// other value is its own form.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
    is_form(out),
    number(value) is None ==> out == value,
    number(value) is Some ==> number(out) is Some && order(value, out) == Ordering::Equal,
))]
#[allow(clippy::cast_possible_truncation, reason = "The bounds of `Int64` are checked first.")]
pub fn number_form(value: Value) -> Value {
    #[cfg(all(verus_keep_ghost, not(feature = "verus")))]
    proof! {
        assert(ten_to(0) == 1);
        if let Value::Int64(whole) = value { assert(whole * ten_to(0) == whole) by (nonlinear_arith) requires ten_to(0) == 1; }
    }
    let Value::Decimal { scale, unscaled } = value else { return value };
    let (unscaled, scale) = reduced(unscaled, scale);
    if scale == 0 && i128::from(i64::MIN) <= unscaled && unscaled <= i128::from(i64::MAX) {
        Value::Int64(unscaled as i64)
    } else {
        Value::Decimal { scale, unscaled }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn numbers_that_tie_have_one_form() {
        let decimal = |unscaled, scale| Value::Decimal { scale, unscaled };
        assert_eq!(number_form(decimal(500, 2)), Value::Int64(5));
        assert_eq!(number_form(Value::Int64(5)), Value::Int64(5));
        assert_eq!(number_form(decimal(-150, 2)), decimal(-15, 1));
        for bound in [i64::MIN, i64::MAX] { assert_eq!(number_form(decimal(i128::from(bound) * 10, 1)), Value::Int64(bound)); }
        assert_eq!(number_form(decimal(i128::from(i64::MAX) + 1, 0)), decimal(i128::from(i64::MAX) + 1, 0));
        assert_eq!(number_form(Value::Null), Value::Null);
    }
}
