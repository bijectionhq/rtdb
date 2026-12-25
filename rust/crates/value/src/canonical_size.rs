use crate::calendar::MILLIS_PER_DAY;
use crate::decimal_text::decimal_text;
use crate::error::{Anomaly, Result};
use crate::logical::TimeUnit;
use crate::ordered::StructFields;
use crate::temporal_text::{
    TextDialect, date as date_text, format_iso_duration, interval as interval_text, interval_parts,
    nanos, time_text, timestamp_with_dialect as timestamp_text,
};
use crate::value::Value;

const MAX_DEPTH: usize = 128;

fn overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::CANONICAL_SIZE_OVERFLOW, "Canonical value measurement exceeded bounds")
}

fn add(total: u64, delta: u64) -> Result<u64> {
    total.checked_add(delta).ok_or_else(overflow)
}

/// Deterministic, allocation-free byte-size measurement over canonical RTDB [`Value`] representations.
///
/// Struct fields are independent of insertion order, so identical logical values always yield identical sizes.
pub fn value_bytes(value: &Value) -> Result<u64> {
    measure_value(value, 0)
}

/// Deterministic byte-size measurement of a document's fields.
pub fn document_bytes(fields: &StructFields<Value>) -> Result<u64> {
    measure_fields(fields, 0)
}

fn measure_fields(fields: &StructFields<Value>, depth: usize) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(overflow());
    }
    let mut total = 1u64;
    for (key, value) in fields {
        total = add(total, 1)?;
        total = add(total, key.len() as u64)?;
        total = add(total, measure_value(value, depth + 1)?)?;
    }
    Ok(total)
}

fn measure_value(value: &Value, depth: usize) -> Result<u64> {
    if depth > MAX_DEPTH {
        return Err(overflow());
    }
    Ok(match value {
        Value::Undefined | Value::Null => 1,
        Value::Bool(_) | Value::I8(_) | Value::U8(_) => 2,
        Value::I16(_) | Value::U16(_) | Value::F16(_) => 3,
        Value::I32(_)
        | Value::U32(_)
        | Value::F32(_)
        | Value::Oid(_)
        | Value::RegClass(_)
        | Value::RegProc(_)
        | Value::DateDay(_)
        | Value::IntervalYearMonth(_) => 5,
        Value::I64(_)
        | Value::U64(_)
        | Value::F64(_)
        | Value::Date(_)
        | Value::DateMilli(_)
        | Value::Time { .. }
        | Value::Duration { .. }
        | Value::IntervalDayTime { .. } => 9,
        Value::Timestamp { timezone, .. } => add(9, timezone.as_ref().map_or(0, |tz| tz.len() as u64))?,
        Value::IntervalMonthDayNano { .. }
        | Value::IntervalMonthDayMicro { .. }
        | Value::Uuid(_)
        | Value::TimestampTzRange(_) => 17,
        Value::Utf8(text) | Value::Uri(text) => add(5, text.len() as u64)?,
        Value::Keyword(keyword) => add(5, keyword.as_str().len() as u64)?,
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => {
            add(5, bytes.len() as u64)?
        }
        Value::Decimal(decimal) => add(9, decimal.unscaled.len() as u64)?,
        Value::List(values) | Value::FixedSizeList(values) => {
            let mut total = 5u64;
            for item in values.iter() {
                total = add(total, measure_value(item.as_ref(), depth + 1)?)?;
            }
            total
        }
        Value::Set(values) => {
            let mut total = 5u64;
            for item in values {
                total = add(total, measure_value(item, depth + 1)?)?;
            }
            total
        }
        Value::Struct(fields) => measure_fields(fields, depth + 1)?,
        Value::Map { entries, .. } => {
            let mut total = 5u64;
            for (key, value) in entries {
                total = add(total, measure_value(key, depth + 1)?)?;
                total = add(total, measure_value(value, depth + 1)?)?;
            }
            total
        }
    })
}

/// Converts a document into a plain JSON object for diagnostic anomaly context.
pub fn document_to_diagnostic_json(fields: &StructFields<Value>) -> Result<serde_json::Value> {
    let mut map = serde_json::Map::with_capacity(fields.len());
    for (key, value) in fields {
        map.insert(key.clone(), value_to_diagnostic_json_inner(value, 0)?);
    }
    Ok(serde_json::Value::Object(map))
}

/// Converts a value into a plain JSON value for diagnostic anomaly context.
pub fn value_to_diagnostic_json(value: &Value) -> Result<serde_json::Value> {
    value_to_diagnostic_json_inner(value, 0)
}

fn value_to_diagnostic_json_inner(value: &Value, depth: usize) -> Result<serde_json::Value> {
    use serde_json::Value as Json;
    if depth > MAX_DEPTH {
        return Err(overflow());
    }
    Ok(match value {
        Value::Undefined | Value::Null => Json::Null,
        Value::Bool(v) => Json::Bool(*v),
        Value::I8(v) => Json::from(*v),
        Value::I16(v) => Json::from(*v),
        Value::I32(v) | Value::Oid(v) | Value::RegClass(v) | Value::RegProc(v) => Json::from(*v),
        Value::I64(v) => Json::from(*v),
        Value::U8(v) => Json::from(*v),
        Value::U16(v) => Json::from(*v),
        Value::U32(v) => Json::from(*v),
        Value::U64(v) => Json::from(*v),
        Value::F16(bits) => float_json(f64::from(half::f16::from_bits(*bits).to_f32())),
        Value::F32(v) => float_json(f64::from(*v)),
        Value::F64(v) => float_json(*v),
        Value::Utf8(v) | Value::Uri(v) => Json::String(v.clone()),
        Value::Keyword(v) => Json::String(v.as_str().into()),
        Value::Binary(v) | Value::FixedSizeBinary(v) => {
            use base64::Engine;
            Json::String(base64::engine::general_purpose::STANDARD.encode(v))
        }
        Value::Decimal(v) => Json::String(decimal_text(v)),
        Value::Uuid(v) => Json::String(uuid::Uuid::from_bytes(*v).to_string()),
        Value::Date(v) => Json::String(v.date().to_string()),
        Value::DateDay(days) => Json::String(date_text(i64::from(*days))?),
        Value::DateMilli(millis) => Json::String(date_text(millis.div_euclid(MILLIS_PER_DAY))?),
        Value::Time { value, unit, .. } => Json::String(time_text(nanos(*value, *unit), false)?),
        Value::Timestamp { value, unit, timezone } => {
            Json::String(timestamp_text(*value, *unit, timezone.as_deref(), TextDialect::Iso8601)?)
        }
        Value::Duration { value, unit } => Json::String(format_iso_duration(nanos(*value, *unit))),
        v @ (Value::IntervalYearMonth(_)
        | Value::IntervalDayTime { .. }
        | Value::IntervalMonthDayMicro { .. }
        | Value::IntervalMonthDayNano { .. }) => {
            #[allow(clippy::expect_used, reason = "`interval_parts` answers each of the four variants this arm matches.")]
            let (months, days, ns) = interval_parts(v).expect("matched interval");
            Json::String(interval_text(months, days, ns))
        }
        Value::TimestampTzRange(period) => {
            let bound = |v: i64, absent: i64| -> Result<Json> {
                if v == absent {
                    Ok(Json::Null)
                } else {
                    Ok(Json::String(timestamp_text(v, TimeUnit::Microsecond, Some("UTC"), TextDialect::Iso8601)?))
                }
            };
            Json::Array(vec![bound(period.lower(), i64::MIN)?, bound(period.upper(), i64::MAX)?])
        }
        Value::List(values) | Value::FixedSizeList(values) => Json::Array(
            values
                .iter()
                .map(|item| value_to_diagnostic_json_inner(item.as_ref(), depth + 1))
                .collect::<Result<_>>()?,
        ),
        Value::Set(values) => Json::Array(
            values
                .iter()
                .map(|item| value_to_diagnostic_json_inner(item, depth + 1))
                .collect::<Result<_>>()?,
        ),
        Value::Struct(fields) => {
            let mut map = serde_json::Map::with_capacity(fields.len());
            for (key, value) in fields {
                map.insert(key.clone(), value_to_diagnostic_json_inner(value, depth + 1)?);
            }
            Json::Object(map)
        }
        Value::Map { entries, .. } => Json::Array(
            entries
                .iter()
                .map(|(key, value)| {
                    Ok(Json::Array(vec![
                        value_to_diagnostic_json_inner(key, depth + 1)?,
                        value_to_diagnostic_json_inner(value, depth + 1)?,
                    ]))
                })
                .collect::<Result<_>>()?,
        ),
    })
}

fn float_json(value: f64) -> serde_json::Value {
    serde_json::Number::from_f64(value)
        .map(serde_json::Value::Number)
        .unwrap_or_else(|| {
            serde_json::Value::String(if value.is_nan() {
                "NaN".into()
            } else if value.is_sign_positive() {
                "Infinity".into()
            } else {
                "-Infinity".into()
            })
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_document_bytes_is_order_independent() {
        let a = StructFields::from([
            ("a".into(), Value::Utf8("alpha".into())),
            ("b".into(), Value::I64(42)),
        ]);
        let b = StructFields::from([
            ("b".into(), Value::I64(42)),
            ("a".into(), Value::Utf8("alpha".into())),
        ]);
        assert_eq!(document_bytes(&a).unwrap(), document_bytes(&b).unwrap());
        assert!(document_bytes(&a).unwrap() > value_bytes(&Value::I64(42)).unwrap());
    }

    #[test]
    fn diagnostic_json_renders_plain_document_values() {
        let doc = StructFields::from([
            ("v".into(), Value::Utf8("value".into())),
            ("n".into(), Value::I64(7)),
        ]);
        assert_eq!(
            document_to_diagnostic_json(&doc).unwrap(),
            serde_json::json!({"v": "value", "n": 7})
        );
    }
}
