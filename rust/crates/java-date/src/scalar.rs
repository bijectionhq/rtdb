use crate::jvm_number::Number;
use rtdb_value::{error::{Anomaly, Result}, numeric_list::NumericCell, logical::ScalarType, timestamp::Timestamp, value::Value};
use rtdb_value::numeric::{floating_cell, floating_value, integer, integer_value, number};

pub fn parse_timestamp(text: &str, timezone: &str) -> Result<Timestamp> {
    if text == "infinity" { return Ok(Timestamp::MAX); }
    if text == "-infinity" { return Ok(Timestamp::MIN); }
    rtdb_value::sql_time::parse_sql_timestamp_instant(text, timezone)?.as_micros()
}

/// `Byte/parseByte` through `Long/parseLong`, which the reference's text casts call.
pub fn parse_java_integer(text: &str, target: &ScalarType) -> Result<i128> {
    let invalid = || number_format(format!("For input string: \"{text}\""));
    let Number::Long(value) = Number::parse_long(text).map_err(|_| invalid())? else { unreachable!() };
    Ok(match target {
        ScalarType::I64 => i128::from(value),
        ScalarType::I32 => i128::from(i32::try_from(value).map_err(|_| invalid())?),
        ScalarType::I8 | ScalarType::I16 => {
            let value = i32::try_from(value).map_err(|_| invalid())?;
            let out_of_range = || number_format(format!("Value out of range. Value:\"{text}\" Radix:10"));
            if *target == ScalarType::I8 { i128::from(i8::try_from(value).map_err(|_| out_of_range())?) }
            else { i128::from(i16::try_from(value).map_err(|_| out_of_range())?) }
        }
        _ => unreachable!(),
    })
}

pub fn parse_java_float(text: &str, target: &ScalarType) -> Result<NumericCell> {
    let trimmed = text.trim_matches(|ch: char| ch <= ' ');
    if trimmed.is_empty() { return Err(number_format("empty String".into())); }
    let number = match target {
        ScalarType::F32 => Number::parse_float(trimmed),
        _ => Number::parse_double(trimmed),
    }.map_err(|_| number_format(format!("For input string: \"{trimmed}\"")))?;
    Ok(match number {
        Number::Float(value) => NumericCell::F32(value),
        Number::Double(value) if *target == ScalarType::F16 => floating_cell(value, target),
        Number::Double(value) => NumericCell::F64(value),
        _ => unreachable!(),
    })
}

pub fn decimal_integer(number: f64) -> Result<i128> {
    if number < i64::MIN as f64 || number > i64::MAX as f64 { return Err(overflow()); }
    Ok(i128::from(number as i64))
}

pub fn float_integer(number: f64) -> Result<i128> {
    if !number.is_finite() || number < i128::MIN as f64 || number >= i128::MAX as f64 { return Err(overflow()); }
    Ok(number.trunc() as i128)
}

pub fn cast_number(value: &Value, target: &ScalarType) -> Result<Value> {
    use ScalarType as S;
    match target {
        S::I8 | S::I16 | S::I32 | S::I64 | S::U8 | S::U16 | S::U32 | S::U64 => {
            let value = match value {
                Value::Utf8(text) => match target {
                    S::I8 | S::I16 | S::I32 | S::I64 => parse_java_integer(text, target)?,
                    _ => text.parse::<i128>().map_err(|_| inapplicable("integer", &[value]))?,
                },
                Value::Bool(value) => i128::from(*value),
                Value::Decimal(value) => {
                    let number = rtdb_value::decimal_float::decimal_bytes_to_f64(&value.unscaled, value.scale);
                    decimal_integer(number)?
                }
                value => if let Some(value) = integer(value) { value } else {
                    let number = number(value).ok_or_else(|| inapplicable("integer", &[value]))?;
                    float_integer(number)?
                },
            };
            integer_value(value, target)
        }
        S::F16 | S::F32 | S::F64 => {
            if let Value::Utf8(text) = value { return parse_java_float(text, target).map(NumericCell::into_value); }
            Ok(floating_value(number(value).ok_or_else(|| inapplicable("float", &[value]))?, target))
        }
        _ => Err(inapplicable("numeric cast", &[value])),
    }
}

fn overflow() -> Anomaly { Anomaly::incorrect("xtdb.expression/overflow-error", "data exception - overflow error") }
fn number_format(message: String) -> Anomaly { Anomaly::incorrect("xtdb.expression/number-format-error", message) }
fn inapplicable(name: &str, values: &[&Value]) -> Anomaly {
    rtdb_value::type_edn::function_type_mismatch(name, &values.iter().map(|value| value.logical_type()).collect::<Vec<_>>())
}
