use num_bigint::BigInt;
use num_traits::{ToPrimitive, Zero};

use crate::{decimal_text::DecimalValue, error::{Anomaly, Result}, numeric_list::NumericCell, logical::ScalarType, value::Value};

pub fn integer(value: &Value) -> Option<i128> {
    match value {
        Value::I8(v) => Some((*v).into()), Value::I16(v) => Some((*v).into()),
        Value::I32(v) => Some((*v).into()), Value::I64(v) => Some((*v).into()),
        Value::U8(v) => Some((*v).into()), Value::U16(v) => Some((*v).into()),
        Value::U32(v) => Some((*v).into()), Value::U64(v) => Some((*v).into()),
        _ => None,
    }
}

pub fn number(value: &Value) -> Option<f64> {
    if let Some(value) = integer(value) { return Some(value as f64); }
    match value {
        Value::F16(bits) => Some(half::f16::from_bits(*bits).to_f64()),
        Value::F32(v) => Some(f64::from(*v)), Value::F64(v) => Some(*v),
        Value::Decimal(value) => Some(crate::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale)),
        _ => None,
    }
}

pub fn integer_value(value: i128, ty: &ScalarType) -> Result<Value> {
    integer_cell(value, ty).map(NumericCell::into_value)
}

pub fn floating_value(value: f64, ty: &ScalarType) -> Value {
    floating_cell(value, ty).into_value()
}

pub fn floating_cell(value: f64, ty: &ScalarType) -> NumericCell {
    match ty { ScalarType::F16 => NumericCell::F16(half::f16::from_f64(value).to_bits()), ScalarType::F32 => NumericCell::F32(value as f32), _ => NumericCell::F64(value) }
}

pub fn integer_cell(value: i128, ty: &ScalarType) -> Result<NumericCell> {
    use NumericCell as N;
    use ScalarType as S;
    macro_rules! checked {
        ($ty:ty, $variant:ident) => { <$ty>::try_from(value).map(N::$variant).map_err(|_| overflow()) };
    }
    match ty {
        S::I8 => checked!(i8, I8), S::I16 => checked!(i16, I16), S::I32 => checked!(i32, I32), S::I64 => checked!(i64, I64),
        S::U8 => checked!(u8, U8), S::U16 => checked!(u16, U16), S::U32 => checked!(u32, U32), S::U64 => checked!(u64, U64),
        _ => Err(crate::compat::type_edn::function_type_mismatch("integer conversion", &[])),
    }
}

fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::EXPRESSION_OVERFLOW, "data exception - overflow error") }
fn number_format(message: String) -> Anomaly { Anomaly::from_code(crate::errors::NUMBER_FORMAT, message) }
fn inapplicable(name: &str, values: &[&Value]) -> Anomaly {
    crate::compat::type_edn::function_type_mismatch(name, &values.iter().map(|value| value.logical_type()).collect::<Vec<_>>())
}

pub fn parse_integer(text: &str, target: &ScalarType) -> Result<i128> {
    let invalid = || number_format(format!("For input string: \"{text}\""));
    let value = text.parse::<i64>().map_err(|_| invalid())?;
    Ok(match target {
        ScalarType::I64 => i128::from(value),
        ScalarType::I32 => i128::from(i32::try_from(value).map_err(|_| invalid())?),
        ScalarType::I8 => i128::from(i8::try_from(value).map_err(|_| number_format(format!("Value out of range: \"{text}\"")))?),
        ScalarType::I16 => i128::from(i16::try_from(value).map_err(|_| number_format(format!("Value out of range: \"{text}\"")))?),
        _ => return Err(crate::compat::type_edn::function_type_mismatch("integer conversion", &[])),
    })
}

pub fn parse_float(text: &str, target: &ScalarType) -> Result<NumericCell> {
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(number_format("empty String".into()));
    }
    let invalid = || number_format(format!("For input string: \"{trimmed}\""));
    Ok(match target {
        ScalarType::F32 => NumericCell::F32(trimmed.parse::<f32>().map_err(|_| invalid())?),
        ScalarType::F16 => floating_cell(trimmed.parse::<f64>().map_err(|_| invalid())?, target),
        _ => NumericCell::F64(trimmed.parse::<f64>().map_err(|_| invalid())?),
    })
}

/// The whole part of a decimal, exact at any scale.
pub fn decimal_integer(value: &DecimalValue) -> Result<i128> {
    let coefficient = BigInt::from_signed_bytes_be(&value.unscaled);
    if coefficient.is_zero() { return Ok(0); }
    let whole = match u32::try_from(value.scale) {
        // A coefficient of at most 256 bits has at most 77 digits, so a larger scale leaves a fraction alone.
        Ok(scale) if scale > 77 => return Ok(0),
        Ok(scale) => coefficient / BigInt::from(10u8).pow(scale),
        // Thirty-nine zeros after a digit are past the 128-bit integers.
        Err(_) if value.scale < -38 => return Err(overflow()),
        Err(_) => coefficient * BigInt::from(10u8).pow(value.scale.unsigned_abs()),
    };
    whole.to_i128().ok_or_else(overflow)
}

pub fn float_integer(number: f64) -> Result<i128> {
    if !number.is_finite() || number < i128::MIN as f64 || number >= i128::MAX as f64 {
        return Err(overflow());
    }
    Ok(number.trunc() as i128)
}

pub fn cast_number(value: &Value, target: &ScalarType) -> Result<Value> {
    use ScalarType as S;
    match target {
        S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 => {
            let value = match value {
                Value::Utf8(text) => match target {
                    S::I8 | S::I16 | S::I32 | S::I64 => parse_integer(text, target)?,
                    _ => text.parse::<i128>().map_err(|_| inapplicable("integer", &[value]))?,
                },
                Value::Bool(value) => i128::from(*value),
                Value::Decimal(value) => i128::from(i64::try_from(decimal_integer(value)?).map_err(|_| overflow())?),
                value => {
                    if let Some(value) = integer(value) {
                        value
                    } else {
                        let number = number(value).ok_or_else(|| inapplicable("integer", &[value]))?;
                        float_integer(number)?
                    }
                }
            };
            integer_value(value, target)
        }
        S::F16 | S::F32 | S::F64 => {
            if let Value::Utf8(text) = value {
                return parse_float(text, target).map(NumericCell::into_value);
            }
            Ok(floating_value(number(value).ok_or_else(|| inapplicable("float", &[value]))?, target))
        }
        _ => Err(inapplicable("numeric cast", &[value])),
    }
}

#[cfg(test)]
mod tests {
    use super::{decimal_integer, DecimalValue};

    fn whole(coefficient: i128, scale: i32) -> Option<i128> {
        decimal_integer(&DecimalValue { unscaled: coefficient.to_be_bytes().into(), precision: 38, scale, bit_width: 128 }).ok()
    }

    #[test]
    fn the_whole_part_of_a_decimal_is_exact_at_any_scale() {
        assert_eq!(whole(9_007_199_254_740_993, 0), Some(9_007_199_254_740_993));
        assert_eq!(whole(99_999_999_999_999_999, 17), Some(0));
        assert_eq!(whole(-19_999_999_999_999_999_999, 19), Some(-1));
        assert_eq!(whole(7, -3), Some(7_000));
        assert_eq!(whole(7, i32::MAX), Some(0));
        assert_eq!(whole(7, i32::MIN), None);
        assert_eq!(whole(0, i32::MIN), Some(0));
        assert_eq!(whole(2, -38), None);
    }
}
