use crate::calendar::MILLIS_PER_DAY;
use crate::decimal_text::{DecimalValue, decimal_text};
use rtdb_value::error::{Anomaly, Result};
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
    Anomaly::from_code(rtdb_value::errors::CANONICAL_SIZE_OVERFLOW, "Canonical value measurement exceeded bounds")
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

/// Starting canonical byte size of an empty document struct.
pub fn empty_document_bytes() -> u64 {
    size_step::head_bytes(Head::Tag)
}

/// Adds one named field with a pre-measured canonical value byte size to a running document total.
pub fn add_field_bytes(total: u64, key_len: usize, value_size: u64) -> Result<u64> {
    let keyed = size_step::field_grown(total, key_len as u64).ok_or_else(overflow)?;
    add(keyed, value_size)
}

/// Canonical byte size of a byte-backed value (`Utf8`, `Uri`, `Keyword`, `Binary`, `FixedSizeBinary`).
pub fn bytes_value_size(len: usize) -> Result<u64> {
    add(size_step::head_bytes(Head::Length), len as u64)
}

/// Canonical byte size of a 1-byte scalar (`Bool`, `I8`, `U8`).
pub fn byte_scalar_size() -> u64 { size_step::head_bytes(Head::Byte) }
/// Canonical byte size of a 2-byte scalar (`I16`, `U16`, `F16`).
pub fn half_scalar_size() -> u64 { size_step::head_bytes(Head::Half) }
/// Canonical byte size of a 4-byte scalar (`I32`, `U32`, `F32`, `Oid`, `RegClass`, `RegProc`, `DateDay`, `IntervalYearMonth`).
pub fn word_scalar_size() -> u64 { size_step::head_bytes(Head::Word) }
/// Canonical byte size of an 8-byte scalar (`I64`, `U64`, `F64`, `Date`, `DateMilli`, `Time`, `Duration`, `IntervalDayTime`)
/// or a `Timestamp` with optional timezone string length.
pub fn long_scalar_size(extra_bytes: usize) -> Result<u64> {
    add(size_step::head_bytes(Head::Long), extra_bytes as u64)
}
/// Canonical byte size of a 16-byte scalar (`Uuid`, `IntervalMonthDayNano`, `IntervalMonthDayMicro`, `TimestampTzRange`).
pub fn wide_scalar_size() -> u64 { size_step::head_bytes(Head::Wide) }

/// Canonical byte size of a flat list/set of byte-backed or null items without materializing a `ListValue`.
pub fn binary_list_bytes<I: IntoIterator<Item = Option<usize>>>(items: I) -> Result<u64> {
    let mut total = size_step::head_bytes(Head::Length);
    let null_size = size_step::head_bytes(Head::Tag);
    for item in items {
        let elem = match item {
            Some(len) => bytes_value_size(len)?,
            None => null_size,
        };
        total = add(total, elem)?;
    }
    Ok(total)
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
    fields_json(fields, 0)
}

/// Converts a value into a plain JSON value for diagnostic anomaly context.
pub fn value_to_diagnostic_json(value: &Value) -> Result<serde_json::Value> {
    value_to_diagnostic_json_inner(value, 0)
}

fn value_to_diagnostic_json_inner(value: &Value, depth: usize) -> Result<serde_json::Value> {
    use serde_json::Value as Json;
    let child = child_depth(depth)?;
    if let Some(plain) = plain_json(value) { return Ok(plain); }
    if let Some(text) = temporal_json_text(value)? { return Ok(Json::String(text)); }
    if let Value::TimestampTzRange(period) = value {
        return Ok(Json::Array(vec![
            period_bound_json(period.lower(), i64::MIN)?, period_bound_json(period.upper(), i64::MAX)?,
        ]));
    }
    match content(value) {
        Content::List(items) => items.iter().map(|item| value_to_diagnostic_json_inner(item.as_ref(), child)).collect(),
        Content::Set(items) => items.iter().map(|item| value_to_diagnostic_json_inner(item, child)).collect(),
        Content::Fields(fields) => fields_json(fields, child),
        Content::Entries(entries) => entries_json(entries, child),
        // Only an undefined and a null value are left.
        Content::Bytes(_) => Ok(Json::Null),
    }
}

fn fields_json(fields: &StructFields<Value>, depth: usize) -> Result<serde_json::Value> {
    let mut map = serde_json::Map::with_capacity(fields.len());
    for (key, value) in fields {
        map.insert(key.clone(), value_to_diagnostic_json_inner(value, depth)?);
    }
    Ok(serde_json::Value::Object(map))
}

fn entries_json(entries: &[(Value, Value)], depth: usize) -> Result<serde_json::Value> {
    entries.iter().map(|(key, value)| {
        Ok(serde_json::Value::Array(vec![
            value_to_diagnostic_json_inner(key, depth)?, value_to_diagnostic_json_inner(value, depth)?,
        ]))
    }).collect()
}

/// The form of a value that is no time and holds no other value. `None` for the others.
fn plain_json(value: &Value) -> Option<serde_json::Value> {
    use serde_json::Value as Json;
    if let Value::Bool(flag) = value { return Some(Json::Bool(*flag)); }
    signed_number(value).map(Json::from)
        .or_else(|| unsigned_number(value).map(Json::from))
        .or_else(|| float_number(value).map(float_json))
        .or_else(|| plain_text(value).map(Json::String))
}

fn signed_number(value: &Value) -> Option<i64> {
    match value {
        Value::I8(v) => Some(i64::from(*v)),
        Value::I16(v) => Some(i64::from(*v)),
        Value::I32(v) | Value::Oid(v) | Value::RegClass(v) | Value::RegProc(v) => Some(i64::from(*v)),
        Value::I64(v) => Some(*v),
        _ => None,
    }
}

fn unsigned_number(value: &Value) -> Option<u64> {
    match value {
        Value::U8(v) => Some(u64::from(*v)),
        Value::U16(v) => Some(u64::from(*v)),
        Value::U32(v) => Some(u64::from(*v)),
        Value::U64(v) => Some(*v),
        _ => None,
    }
}

fn float_number(value: &Value) -> Option<f64> {
    match value {
        Value::F16(bits) => Some(f64::from(half::f16::from_bits(*bits).to_f32())),
        Value::F32(v) => Some(f64::from(*v)),
        Value::F64(v) => Some(*v),
        _ => None,
    }
}

fn plain_text(value: &Value) -> Option<String> {
    use base64::Engine;
    match value {
        Value::Utf8(v) | Value::Uri(v) => Some(v.clone()),
        Value::Keyword(v) => Some(v.as_str().into()),
        Value::Binary(v) | Value::FixedSizeBinary(v) => Some(base64::engine::general_purpose::STANDARD.encode(v)),
        Value::Decimal(v) => Some(decimal_text(v)),
        Value::Uuid(v) => Some(uuid::Uuid::from_bytes(*v).to_string()),
        _ => None,
    }
}

/// The text of a date, a time, a duration or an interval. `None` for every other value.
fn temporal_json_text(value: &Value) -> Result<Option<String>> {
    match value {
        Value::Date(v) => Ok(Some(v.date().to_string())),
        Value::DateDay(days) => date_text(i64::from(*days)).map(Some),
        Value::DateMilli(millis) => date_text(millis.div_euclid(MILLIS_PER_DAY)).map(Some),
        Value::Time { value, unit, .. } => time_text(nanos(*value, *unit), false).map(Some),
        Value::Timestamp { value, unit, timezone } => {
            timestamp_text(*value, *unit, timezone.as_deref(), TextDialect::Iso8601).map(Some)
        }
        Value::Duration { value, unit } => Ok(Some(format_iso_duration(nanos(*value, *unit)))),
        other => Ok(interval_parts(other).map(|(months, days, ns)| interval_text(months, days, ns))),
    }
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

    #[test]
    fn every_kind_of_leaf_has_its_diagnostic_form() {
        for (value, json) in [
            (Value::Undefined, serde_json::json!(null)),
            (Value::Null, serde_json::json!(null)),
            (Value::Bool(false), serde_json::json!(false)),
            (Value::I8(-1), serde_json::json!(-1)),
            (Value::I16(2), serde_json::json!(2)),
            (Value::I32(-3), serde_json::json!(-3)),
            (Value::I64(i64::MIN), serde_json::json!(i64::MIN)),
            (Value::Oid(4), serde_json::json!(4)),
            (Value::RegClass(5), serde_json::json!(5)),
            (Value::RegProc(6), serde_json::json!(6)),
            (Value::U8(7), serde_json::json!(7)),
            (Value::U16(8), serde_json::json!(8)),
            (Value::U32(9), serde_json::json!(9)),
            (Value::U64(u64::MAX), serde_json::json!(u64::MAX)),
            (Value::F16(0x3c00), serde_json::json!(1.0)),
            (Value::F32(0.5), serde_json::json!(0.5)),
            (Value::F64(f64::NEG_INFINITY), serde_json::json!("-Infinity")),
            (Value::Uri("a:b".into()), serde_json::json!("a:b")),
            (Value::Binary(vec![0, 1]), serde_json::json!("AAE=")),
            (Value::FixedSizeBinary(vec![0, 1]), serde_json::json!("AAE=")),
            (Value::Uuid([0; 16]), serde_json::json!("00000000-0000-0000-0000-000000000000")),
            (Value::DateDay(0), serde_json::json!("1970-01-01")),
            (Value::DateMilli(-1), serde_json::json!("1969-12-31")),
        ] {
            assert_eq!(value_to_diagnostic_json(&value).unwrap(), json, "{value:?}");
        }
        for value in [
            Value::Time { value: 1, unit: TimeUnit::Second, bit_width: 32 },
            Value::Duration { value: 1, unit: TimeUnit::Second },
            Value::IntervalYearMonth(1),
            Value::IntervalDayTime { days: 1, milliseconds: 1 },
            Value::IntervalMonthDayNano { months: 1, days: 1, nanoseconds: 1 },
            Value::IntervalMonthDayMicro { months: 1, days: 1, nanoseconds: 1_000 },
        ] {
            assert!(value_to_diagnostic_json(&value).unwrap().is_string(), "{value:?}");
        }
    }
}
