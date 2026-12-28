//! Shared constants and scalar validation helpers for typed row cell codecs.

#[path = "common_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod common_step;

use rtdb_typed_model::model::ColumnRules;
use rtdb_typed_model::model::{ColumnType, MAX_DECIMAL_PRECISION, Value};
use rtdb_value::error::{Anomaly, Result};

pub(super) fn invalid(message: impl rtdb_value::error::Wording) -> Anomaly {
    Anomaly::from_code(crate::errors::STORED_ROW, message)
}

pub(super) fn type_mismatch(ty: &ColumnType) -> Anomaly {
    invalid(format!("A stored cell does not have its column's type {ty:?}"))
}

pub(super) fn decimal_value(ty: &ColumnType, scale: i32, unscaled: i128) -> Result<Value> {
    let ColumnType::Decimal { precision, scale: declared } = *ty else { return Err(type_mismatch(ty)); };
    let exponent = common_step::decimal_exponent(precision, declared, scale, MAX_DECIMAL_PRECISION)
        .ok_or_else(|| type_mismatch(ty))?;
    if !common_step::coefficient_fits(unscaled, 10_i128.pow(exponent)) { return Err(type_mismatch(ty)); }
    Ok(Value::Decimal { scale: declared, unscaled })
}

#[cfg(test)]
#[test]
fn stored_decimals_follow_column_admission() {
    for (precision, declared) in [(0, 0), (1, 0), (2, 2), (2, 3), (38, 1), (39, 0)] {
        let ty = ColumnType::Decimal { precision, scale: declared };
        for scale in [-1, 0, 1, 2, 3, 256] {
            for unscaled in [i128::MIN, -100, -99, 0, 99, 100, i128::MAX] {
                let expected = u8::try_from(scale).ok().map(|scale| Value::Decimal { scale, unscaled })
                    .filter(|value| ty.admits(value));
                assert_eq!(decimal_value(&ty, scale, unscaled).ok(), expected);
            }
        }
    }
    assert!(decimal_value(&ColumnType::Int64, 0, 1).is_err());
}
