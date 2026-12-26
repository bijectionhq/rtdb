use crate::calendar::MILLIS_PER_DAY;
use crate::decimal_text::{DecimalValue, decimal_text};
use crate::error::{Anomaly, Result};
use crate::list_value::ListValue;
use crate::logical::TimeUnit;
use crate::ordered::StructFields;
use crate::temporal_text::{
    TextDialect, date as date_text, format_iso_duration, interval as interval_text, interval_parts,
    nanos, time_text, timestamp_with_dialect as timestamp_text,
};
use crate::value::Value;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod size_step;

use size_step::{Head, NoNumber};

fn overflow() -> Anomaly {
    Anomaly::from_code(crate::errors::CANONICAL_SIZE_OVERFLOW, "Canonical value measurement exceeded bounds")
}

fn child_depth(depth: usize) -> Result<usize> {
    size_step::child_depth(depth).ok_or_else(overflow)
}

fn add(total: u64, delta: u64) -> Result<u64> {
    size_step::grown(total, delta).ok_or_else(overflow)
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
    let child = child_depth(depth)?;
    let mut total = size_step::head_bytes(Head::Tag);
    for (key, value) in fields {
        total = size_step::field_grown(total, key.len() as u64).ok_or_else(overflow)?;
        total = add(total, measure_value(value, child)?)?;
    }
    Ok(total)
}

fn measure_entries(mut total: u64, entries: &[(Value, Value)], depth: usize) -> Result<u64> {
    for (key, value) in entries {
        let (key, value) = (measure_value(key, depth)?, measure_value(value, depth)?);
        total = size_step::entry_grown(total, key, value).ok_or_else(overflow)?;
    }
    Ok(total)
}

/// What the kind of `value` takes, without its [`content`].
fn head(value: &Value) -> Head {
    match value {
        Value::Undefined | Value::Null | Value::Struct(_) => Head::Tag,
        Value::Bool(_) | Value::I8(_) | Value::U8(_) => Head::Byte,
        Value::I16(_) | Value::U16(_) | Value::F16(_) => Head::Half,
        Value::I32(_) | Value::U32(_) | Value::F32(_) | Value::Oid(_) | Value::RegClass(_) | Value::RegProc(_)
        | Value::DateDay(_) | Value::IntervalYearMonth(_) => Head::Word,
        Value::Utf8(_) | Value::Uri(_) | Value::Keyword(_) | Value::Binary(_) | Value::FixedSizeBinary(_)
        | Value::List(_) | Value::FixedSizeList(_) | Value::Set(_) | Value::Map { .. } => Head::Length,
        Value::I64(_) | Value::U64(_) | Value::F64(_) | Value::Date(_) | Value::DateMilli(_) | Value::Time { .. }
        | Value::Duration { .. } | Value::IntervalDayTime { .. } | Value::Timestamp { .. } | Value::Decimal(_) => Head::Long,
        Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. } | Value::Uuid(_)
        | Value::TimestampTzRange(_) => Head::Wide,
    }
}

/// What a value holds beyond its [`head`].
enum Content<'a> {
    /// So many bytes of its own.
    Bytes(usize),
    List(&'a ListValue),
    Set(&'a [Value]),
    Fields(&'a StructFields<Value>),
    Entries(&'a [(Value, Value)]),
}

fn content(value: &Value) -> Content<'_> {
    match value {
        Value::Utf8(text) | Value::Uri(text) | Value::Timestamp { timezone: Some(text), .. } => Content::Bytes(text.len()),
        Value::Keyword(keyword) => Content::Bytes(keyword.as_str().len()),
        Value::Binary(bytes) | Value::FixedSizeBinary(bytes) | Value::Decimal(DecimalValue { unscaled: bytes, .. }) => {
            Content::Bytes(bytes.len())
        }
        Value::List(items) | Value::FixedSizeList(items) => Content::List(items),
        Value::Set(items) => Content::Set(items),
        Value::Struct(fields) => Content::Fields(fields),
        Value::Map { entries, .. } => Content::Entries(entries),
        Value::Undefined | Value::Null | Value::Bool(_) | Value::I8(_) | Value::I16(_) | Value::I32(_) | Value::I64(_)
        | Value::U8(_) | Value::U16(_) | Value::U32(_) | Value::U64(_) | Value::F16(_) | Value::F32(_) | Value::F64(_)
        | Value::Date(_) | Value::DateDay(_) | Value::DateMilli(_) | Value::Time { .. } | Value::Duration { .. }
        | Value::Timestamp { timezone: None, .. } | Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. }
        | Value::IntervalMonthDayNano { .. } | Value::IntervalMonthDayMicro { .. } | Value::Uuid(_) | Value::Oid(_)
        | Value::RegClass(_) | Value::RegProc(_) | Value::TimestampTzRange(_) => Content::Bytes(0),
    }
}

fn measure_value(value: &Value, depth: usize) -> Result<u64> {
    let child = child_depth(depth)?;
    let own = size_step::head_bytes(head(value));
    match content(value) {
        Content::Bytes(held) => add(own, held as u64),
        Content::List(items) => items.iter().try_fold(own, |total, item| add(total, measure_value(item.as_ref(), child)?)),
        Content::Set(items) => items.iter().try_fold(own, |total, item| add(total, measure_value(item, child)?)),
        Content::Fields(fields) => measure_fields(fields, child),
        Content::Entries(entries) => measure_entries(own, entries, child),
    }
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
    let child = child_depth(depth)?;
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
        Value::TimestampTzRange(period) => Json::Array(vec![
            period_bound_json(period.lower(), i64::MIN)?, period_bound_json(period.upper(), i64::MAX)?,
        ]),
        Value::List(values) | Value::FixedSizeList(values) => Json::Array(
            values
                .iter()
                .map(|item| value_to_diagnostic_json_inner(item.as_ref(), child))
                .collect::<Result<_>>()?,
        ),
        Value::Set(values) => Json::Array(
            values
                .iter()
                .map(|item| value_to_diagnostic_json_inner(item, child))
                .collect::<Result<_>>()?,
        ),
        Value::Struct(fields) => {
            let mut map = serde_json::Map::with_capacity(fields.len());
            for (key, value) in fields {
                map.insert(key.clone(), value_to_diagnostic_json_inner(value, child)?);
            }
            Json::Object(map)
        }
        Value::Map { entries, .. } => Json::Array(
            entries
                .iter()
                .map(|(key, value)| {
                    Ok(Json::Array(vec![
                        value_to_diagnostic_json_inner(key, child)?,
                        value_to_diagnostic_json_inner(value, child)?,
                    ]))
                })
                .collect::<Result<_>>()?,
        ),
    })
}

/// One bound of a period, or null where `open` stands for no bound.
fn period_bound_json(value: i64, open: i64) -> Result<serde_json::Value> {
    size_step::bound(value, open).map_or(Ok(serde_json::Value::Null), |micros| {
        timestamp_text(micros, TimeUnit::Microsecond, Some("UTC"), TextDialect::Iso8601).map(serde_json::Value::String)
    })
}

fn float_json(value: f64) -> serde_json::Value {
    serde_json::Number::from_f64(value)
        .map_or_else(|| serde_json::Value::String(no_number_text(value).into()), serde_json::Value::Number)
}

fn no_number_text(value: f64) -> &'static str {
    match size_step::no_number(value.is_nan(), value.is_sign_positive()) {
        NoNumber::NotANumber => "NaN",
        NoNumber::Infinity => "Infinity",
        NoNumber::NegativeInfinity => "-Infinity",
    }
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
        assert_eq!(document_bytes(&a).unwrap(), 1 + (1 + 1 + 5 + 5) + (1 + 1 + 9));
        assert_eq!(document_bytes(&a).unwrap(), document_bytes(&b).unwrap());
        assert_eq!(size_step::field_grown(u64::MAX - 2, 1), Some(u64::MAX));
        assert!(add(u64::MAX, 1).is_err());
        assert_eq!(size_step::field_grown(u64::MAX - 2, 2), None);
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
