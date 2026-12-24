use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};

use crate::{coercion::{Width, narrowed}, decimal_text::DecimalValue, error::{Anomaly, Result}, nearest_integer::{Tie, takes_next}, numeric_list::NumericCell, logical::ScalarType, truth::Order, value::Value, whole_part::{WholePart, whole_part}};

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

/// The REAL nearest to a number. It is rounded once: through a DOUBLE, a BIGINT or a decimal just past the middle of two
/// REAL values would fall back on it and then go to the even one.
pub fn real(value: &Value) -> Option<f32> {
    if let Some(value) = integer(value) { return Some(value as f32); }
    match value {
        Value::F16(bits) => Some(half::f16::from_bits(*bits).to_f32()),
        Value::F32(v) => Some(*v), Value::F64(v) => Some(*v as f32),
        Value::Decimal(value) => Some(crate::decimal_float::decimal_bytes_to_f32(&value.unscaled, value.scale)),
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
        S::I8 => Ok(N::I8(narrowed(value, Width::W8)? as i8)), S::I16 => Ok(N::I16(narrowed(value, Width::W16)? as i16)),
        S::I32 => Ok(N::I32(narrowed(value, Width::W32)? as i32)), S::I64 => Ok(N::I64(narrowed(value, Width::W64)?)),
        S::U8 => checked!(u8, U8), S::U16 => checked!(u16, U16), S::U32 => checked!(u32, U32), S::U64 => checked!(u64, U64),
        _ => Err(crate::compat::type_edn::function_type_mismatch("integer conversion", &[])),
    }
}

fn overflow() -> Anomaly { Anomaly::from_code(crate::errors::OVERFLOW_ERROR, "data exception - overflow error") }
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
    let whole = match whole_part(value.scale) {
        WholePart::Zero => return Ok(0),
        WholePart::Over(power) => coefficient / BigInt::from(10u8).pow(power),
        WholePart::Times(power) => coefficient * BigInt::from(10u8).pow(power),
        WholePart::Outside => return Err(overflow()),
    };
    whole.to_i128().ok_or_else(overflow)
}

pub fn float_integer(number: f64) -> Result<i128> {
    if !number.is_finite() || number < i128::MIN as f64 || number >= i128::MAX as f64 {
        return Err(overflow());
    }
    Ok(number.trunc() as i128)
}

/// Whether the REAL of a number lost it: a finite number became infinite, or a number that is not zero became zero.
pub fn real_is_lost(number: f64, real: f32) -> bool {
    (real.is_infinite() && number.is_finite()) || (real == 0.0 && number != 0.0)
}

/// Whether the REAL read from a text lost its number. `Infinity` and `NaN` have no digit, and an exponent is not a value.
pub fn text_is_lost(text: &str, real: f32) -> bool {
    let digits = text.split(['e', 'E']).next().unwrap_or_default();
    (real.is_infinite() && digits.bytes().any(|digit| digit.is_ascii_digit()))
        || (real == 0.0 && digits.bytes().any(|digit| matches!(digit, b'1'..=b'9')))
}

/// The REAL nearest to a value, refused where it lost the value: the SQL cast to REAL.
pub fn sql_real(value: &Value) -> Result<f32> {
    if let Value::Utf8(text) = value {
        let NumericCell::F32(real) = parse_float(text, &ScalarType::F32)? else { return Err(past_real()); };
        return if text_is_lost(text, real) { Err(past_real()) } else { Ok(real) };
    }
    let nearest = real(value).ok_or_else(|| inapplicable("float", &[value]))?;
    let lost = match value {
        Value::Decimal(decimal) => nearest.is_infinite() || (nearest == 0.0 && decimal.unscaled.iter().any(|byte| *byte != 0)),
        value => number(value).is_some_and(|number| real_is_lost(number, nearest)),
    };
    if lost { Err(past_real()) } else { Ok(nearest) }
}

pub fn past_real() -> Anomaly { Anomaly::from_code(crate::errors::OVERFLOW_ERROR, "The value is outside the range of REAL") }

/// The integer nearest to a decimal, a half away from zero: the SQL cast of a DECIMAL to an integer type.
pub fn nearest_decimal_integer(value: &DecimalValue) -> Result<i128> {
    let coefficient = BigInt::from_signed_bytes_be(&value.unscaled);
    let WholePart::Over(power) = whole_part(value.scale) else {
        // Past 77 digits of scale every 256-bit coefficient is below a half, and without a fraction nothing is rounded.
        return decimal_integer(value);
    };
    let divisor = BigInt::from(10u8).pow(power);
    let size = coefficient.abs();
    let whole = &size / &divisor;
    let rest = size - &whole * &divisor;
    let up = takes_next(Order::from((rest * 2u8).cmp(&divisor)), Tie::Away, whole.bit(0));
    let nearest = whole + u8::from(up);
    (if coefficient.is_negative() { -nearest } else { nearest }).to_i128().ok_or_else(overflow)
}

/// The integer nearest to a float, a half to the even one: the SQL cast of a REAL or DOUBLE to an integer type.
pub fn nearest_float_integer(number: f64) -> Result<i128> {
    let size = number.abs();
    if !number.is_finite() || size >= i128::MAX as f64 {
        return Err(overflow());
    }
    // A float with a fraction is below 2^53, so the difference is exact.
    let whole = size.trunc();
    let rest = (size - whole).partial_cmp(&0.5).ok_or_else(overflow)?;
    let nearest = whole as i128 + i128::from(takes_next(Order::from(rest), Tie::Even, whole % 2.0 == 1.0));
    Ok(if number < 0.0 { -nearest } else { nearest })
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
            if *target == S::F32 {
                return real(value).map(Value::F32).ok_or_else(|| inapplicable("float", &[value]));
            }
            Ok(floating_value(number(value).ok_or_else(|| inapplicable("float", &[value]))?, target))
        }
        _ => Err(inapplicable("numeric cast", &[value])),
    }
}

#[cfg(test)]
mod tests {
    use num_bigint::BigInt;

    use super::{decimal_integer, nearest_decimal_integer, nearest_float_integer, real, sql_real, DecimalValue, Value};

    fn whole(coefficient: i128, scale: i32) -> Option<i128> {
        decimal_integer(&DecimalValue { unscaled: coefficient.to_be_bytes().into(), precision: 38, scale, bit_width: 128 }).ok()
    }

    #[test]
    fn a_number_is_rounded_once_to_a_real() {
        let past_the_middle = (1i64 << 60) + (1 << 36) + 1;
        assert_eq!(real(&Value::I64(past_the_middle)), Some(((1u64 << 60) + (1 << 37)) as f32));
        assert_eq!(past_the_middle as f64 as f32, (1u64 << 60) as f32);
        let decimal = |coefficient: i128, scale| real(&Value::Decimal(DecimalValue {
            unscaled: coefficient.to_be_bytes().into(), precision: 38, scale, bit_width: 128,
        }));
        assert_eq!(decimal(1_000_000_059_604_644_775_390_625_000_001, 30), Some(1.0 + f32::EPSILON));
        assert_eq!(decimal(-1_000_000_059_604_644_775_390_625, 24), Some(-1.0));
        assert_eq!((decimal(7, -3), decimal(0, -3), decimal(1, 60)), (Some(7_000.0), Some(0.0), Some(0.0)));
        assert_eq!((decimal(1, -39), decimal(-1, -39)), (Some(f32::INFINITY), Some(f32::NEG_INFINITY)));
        assert_eq!((real(&Value::F64(0.1)), real(&Value::Null)), (Some(0.1), None));
    }

    #[test]
    fn a_float_goes_to_the_nearest_integer_and_a_half_to_the_even_one() {
        for (number, nearest) in [
            (2.7, 3), (2.2, 2), (0.5, 0), (1.5, 2), (2.5, 2), (0.0, 0), (0.49999999999999994, 0), (4503599627370497.5, 4503599627370498),
            (4503599627370496.5, 4503599627370496), (9007199254740993.0, 9007199254740992), (1.0e30, 1.0e30 as i128),
        ] {
            assert_eq!(nearest_float_integer(number).unwrap(), nearest, "{number}");
            assert_eq!(nearest_float_integer(-number).unwrap(), -nearest, "-{number}");
        }
        for number in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY, 2.0f64.powi(127), f64::MAX] {
            assert!(nearest_float_integer(number).is_err(), "{number}");
        }
    }

    #[test]
    fn a_decimal_goes_to_the_nearest_integer_and_a_half_away_from_zero() {
        let nearest = |coefficient: i128, scale| nearest_decimal_integer(&DecimalValue {
            unscaled: coefficient.to_be_bytes().into(), precision: 38, scale, bit_width: 128,
        }).ok();
        for (coefficient, scale, expected) in [
            (27, 1, 3), (25, 1, 3), (24, 1, 2), (5, 1, 1), (49, 2, 0), (15, 1, 2), (0, 5, 0), (99_999_999_999_999_999, 17, 1), (7, 0, 7), (7, -3, 7_000),
            (i128::MAX, 38, 2), (i128::MAX, 39, 0), (i128::MAX, 78, 0), (7, i32::MAX, 0),
        ] {
            assert_eq!(nearest(coefficient, scale), Some(expected), "{coefficient} at {scale}");
            assert_eq!(nearest(-coefficient, scale), Some(-expected), "-{coefficient} at {scale}");
        }
        assert_eq!((nearest(7, -39), nearest(0, i32::MIN)), (None, Some(0)));
        let half = |digits: usize| nearest_decimal_integer(&DecimalValue {
            unscaled: (BigInt::from(5u8) * BigInt::from(10u8).pow(digits as u32 - 1)).to_signed_bytes_be(),
            precision: 76, scale: digits as i32, bit_width: 256,
        }).unwrap();
        assert_eq!((half(39), half(76)), (1, 1));
    }

    #[test]
    fn a_real_that_lost_its_number_is_refused() {
        let decimal = |coefficient: i128, scale| Value::Decimal(DecimalValue { unscaled: coefficient.to_be_bytes().into(), precision: 38, scale, bit_width: 128 });
        for lost in [
            Value::F64(3.5e38), Value::F64(-3.5e38), Value::F64(1.0e-46), Value::F64(-1.0e-46), Value::F64(f64::MAX),
            decimal(35, -37), decimal(-35, -37), decimal(1, 46), decimal(1, 400), decimal(1, -400),
            Value::Utf8("3.5e38".into()), Value::Utf8("-1e400".into()), Value::Utf8(" 1e-46 ".into()), Value::Utf8("0.0001E-50".into()),
        ] {
            assert_eq!(sql_real(&lost).unwrap_err().code, crate::errors::OVERFLOW_ERROR, "{lost:?}");
        }
        for (kept, real) in [
            (Value::F64(f64::from(f32::MAX)), f32::MAX), (Value::F64(1.0e-45), f32::from_bits(1)), (Value::F64(0.0), 0.0), (Value::F64(f64::INFINITY), f32::INFINITY),
            (Value::Utf8("-infinity".into()), f32::NEG_INFINITY), (Value::Utf8("0e99".into()), 0.0), (Value::Utf8("1e-45".into()), f32::from_bits(1)),
            (decimal(0, 60), 0.0), (decimal(1, -38), 1.0e38), (Value::I64(i64::MIN), i64::MIN as f32),
        ] {
            assert_eq!(sql_real(&kept).unwrap(), real, "{kept:?}");
        }
        assert!(sql_real(&Value::F64(f64::NAN)).unwrap().is_nan());
        assert!(sql_real(&Value::Utf8("1.0x".into())).is_err());
    }

    #[test]
    fn the_whole_part_of_a_decimal_is_exact_at_any_scale() {
        assert_eq!(whole(9_007_199_254_740_993, 0), Some(9_007_199_254_740_993));
        assert_eq!(whole(99_999_999_999_999_999, 17), Some(0));
        assert_eq!(whole(-19_999_999_999_999_999_999, 19), Some(-1));
        assert_eq!(whole(7, -3), Some(7_000));
        assert_eq!(whole(i128::MAX, 78), Some(0));
        assert_eq!(whole(7, i32::MAX), Some(0));
        assert_eq!(whole(7, -39), None);
        assert_eq!(whole(7, i32::MIN), None);
        assert_eq!(whole(0, i32::MIN), Some(0));
        assert_eq!(whole(2, -38), None);
    }
}
