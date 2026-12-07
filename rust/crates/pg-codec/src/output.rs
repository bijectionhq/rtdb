use std::collections::BTreeMap;
use std::io::{self, Write};
use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::temporal_text::{
    TextDialect, date as date_text, format_iso_duration as duration_text, interval as interval_text,
    nanos,
};
use rtdb_value::transit_value::TransitValue;
use rtdb_value::{error::{Anomaly, Result}, logical::TimeUnit, value::Value};
use crate::{
    EncodedValue, PgType,
    binary::{PG_EPOCH_DAYS, PG_EPOCH_MICROS},
    errors::{
        DATE_OUT_OF_RANGE, INCOMPATIBLE_VALUE, INTEGER_OUT_OF_RANGE, JSON_ENCODE,
        UNSUPPORTED_VALUE_OPERATION, invalid, size_error, temporal_overflow,
    },
};

mod arrow;
pub use arrow::{ArrowWrite, CellEncoder, encode_arrow, write_arrow_cell};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Format { Text, Binary }
impl Format {
    pub fn from_code(code: i16) -> Result<Self> { match code { 0 => Ok(Self::Text), 1 => Ok(Self::Binary), _ => Err(invalid("PostgreSQL format code must be zero or one")) } }
    pub fn code(self) -> i16 { match self { Self::Text => 0, Self::Binary => 1 } }
}

#[derive(Debug, Default)]
pub struct SessionEnvironment { parameters: BTreeMap<String, Option<String>>, _reservation: Option<Arc<MemoryReservation>> }
impl SessionEnvironment {
    pub fn new<'a>(parameters: impl Iterator<Item = (&'a str, Option<&'a str>)> + Clone, timezone: &str, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = parameters.clone().try_fold(timezone.len() + 1024, |bytes, (key, value)| bytes.checked_add(key.len()).and_then(|n| n.checked_add(value.map_or(0, str::len))).and_then(|n| n.checked_add(256)).ok_or_else(size_error))?;
        let reservation = memory.reserve(bytes)?;
        let mut parameters: BTreeMap<_, _> = parameters.map(|(key, value)| (key.to_owned(), value.map(str::to_owned))).collect();
        parameters.insert("timezone".into(), Some(timezone.into()));
        Ok(Self { parameters, _reservation: Some(reservation) })
    }
    pub fn parameter(&self, name: &str) -> Option<&str> { self.parameters.get(name).and_then(Option::as_deref) }
    pub fn fallback(&self) -> PgType { Self::fallback_for(self.parameter("fallback_output_format")) }
    /// The type a `Default` column takes under a session's `fallback_output_format` setting.
    pub fn fallback_for(setting: Option<&str>) -> PgType { match setting.map(str::to_ascii_lowercase).as_deref() { Some("json-ld" | "json_ld") => PgType::JsonLd, Some("transit") => PgType::Transit, _ => PgType::Json } }
}

/// Null and undefined produce no payload; other values retain their serialization reservation in the result.
pub fn encode(ty: PgType, format: Format, value: &Value, environment: &SessionEnvironment, memory: &Arc<MemoryBudget>) -> Result<Option<EncodedValue>> {
    if matches!(value, Value::Null | Value::Undefined) { return Ok(None); }
    let mut bound = value.retained_bytes()?.checked_mul(32).and_then(|n| n.checked_add(8192)).ok_or_else(size_error)?;
    if ty == PgType::Numeric && format == Format::Binary {
        if let Value::Decimal(value) = value { bound = bound.checked_add(crate::binary::numeric_allocation_bound(&value.unscaled, value.scale)?).ok_or_else(size_error)?; }
    }
    let reservation = memory.reserve(bound)?;
    let bytes = encode_value(ty, format, value, environment)?;
    if bytes.capacity() > reservation.bytes() { return Err(size_error()); }
    Ok(Some(EncodedValue { bytes, _reservation: reservation }))
}

/// Requires caller-owned scratch and output reservations; use `encode` for a retained payload owner.
/// Unadmitted calendar objects are rejected; this surface encodes completed vector cells.
pub fn encode_value(mut ty: PgType, format: Format, value: &Value, environment: &SessionEnvironment) -> Result<Vec<u8>> {
    if value.has_calendar_object() { return Err(invalid("PostgreSQL output requires admitted calendar values")); }
    if ty == PgType::Default { ty = environment.fallback(); }
    let binary = format == Format::Binary;
    let bytes = match ty {
        PgType::Int2 | PgType::Int4 | PgType::Int8 => {
            let integer = rtdb_value::numeric::integer(value).ok_or_else(|| incompatible(ty, value))?;
            integer_bytes(ty, format, integer)?
        }
        PgType::Float4 => {
            let number = match value {
                Value::F32(number) => *number,
                value => rtdb_value::numeric::number(value).ok_or_else(|| incompatible(ty, value))? as f32,
            };
            if binary { number.to_be_bytes().to_vec() }
            else { rtdb_value::float_text::java_f32_text(number).into_bytes() }
        }
        PgType::Float8 => {
            let number = rtdb_value::numeric::number(value).ok_or_else(|| incompatible(ty, value))?;
            if binary { number.to_be_bytes().to_vec() }
            else { rtdb_value::float_text::java_f64_text(number).into_bytes() }
        }
        PgType::Bool => { let Value::Bool(value) = value else { return Err(incompatible(ty, value)); }; if binary { vec![u8::from(*value)] } else { if *value { b"t" } else { b"f" }.to_vec() } }
        PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword => match value { Value::Utf8(value) => value.as_bytes().to_vec(), Value::Keyword(value) => value.as_str().as_bytes().to_vec(), _ => return Err(incompatible(ty, value)) },
        PgType::Numeric => { let Value::Decimal(decimal) = value else { return Err(incompatible(ty, value)); }; if binary { crate::binary::numeric_write(&decimal.unscaled, decimal.scale)? } else { decimal_text(decimal).into_bytes() } }
        PgType::Timestamp | PgType::TimestampTz => {
            let Value::Timestamp { value, unit, timezone } = value else { return Err(incompatible(ty, value)); };
            encode_timestamp(format, *value, *unit, timezone.as_deref(), ty == PgType::TimestampTz, environment)?
        }
        PgType::Date => {
            let days = value.date_days().ok_or_else(|| incompatible(ty, value))?;
            if binary {
                date_binary(days)?.to_vec()
            } else { date_text(days)?.into_bytes() }
        }
        PgType::Time => { let Value::Time { value, unit, .. } = value else { return Err(incompatible(ty, value)); }; let value = nanos(*value, *unit); if binary { time_binary(value)?.to_vec() } else { time_text(value, true)?.into_bytes() } }
        PgType::Interval => { let (months, days, nanos) = interval_parts(value)?; interval_text(months, days, nanos / 1000 * 1000).into_bytes() }
        PgType::Duration => { if binary { return Err(unsupported(ty, "binary writer")); } let Value::Duration { value, unit } = value else { return Err(incompatible(ty, value)); }; duration_text(nanos(*value, *unit)).into_bytes() }
        PgType::TsTzRange => { let Value::TimestampTzRange { lower, upper } = value else { return Err(incompatible(ty, value)); }; let mut output = Vec::new(); write_range(*lower, *upper, &mut output)?; output }
        PgType::Bytes => { let bytes = match value { Value::Binary(bytes) | Value::FixedSizeBinary(bytes) => bytes, _ => return Err(incompatible(ty, value)) }; if binary { bytes.clone() } else { let mut output = String::from("\\x"); for byte in bytes { use std::fmt::Write; write!(&mut output, "{byte:02x}").map_err(invalid)?; } output.into_bytes() } }
        PgType::Uuid => { let Value::Uuid(bytes) = value else { return Err(incompatible(ty, value)); }; if binary { bytes.to_vec() } else { uuid::Uuid::from_bytes(*bytes).to_string().into_bytes() } }
        PgType::Oid | PgType::RegClass | PgType::RegProc => { let number = match value { Value::Oid(value) | Value::RegClass(value) | Value::RegProc(value) | Value::I32(value) => *value as u32, _ => return Err(incompatible(ty, value)) }; number.to_string().into_bytes() }
        PgType::Int4s | PgType::Int8s | PgType::Texts | PgType::Float4s | PgType::Float8s => array_write(ty, format, value, environment)?,
        PgType::Json | PgType::JsonLd => { let mut output = String::new(); json(value, ty == PgType::JsonLd, &mut output, 0)?; output.into_bytes() }
        PgType::Transit => rtdb_format::transit::encode_json(&to_transit(value)?)?,
        PgType::Jsonb => return Err(unsupported(ty, "writer")),
        PgType::Default => return Err(unsupported(ty, "writer")),
    };
    Ok(bytes)
}

pub fn encode_timestamp(format: Format, value: i64, unit: TimeUnit, timezone: Option<&str>, zoned: bool, environment: &SessionEnvironment) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    write_timestamp(format, value, unit, timezone, zoned, environment, &mut output)?;
    Ok(output)
}

fn write_timestamp(format: Format, value: i64, unit: TimeUnit, timezone: Option<&str>, zoned: bool, environment: &SessionEnvironment, output: &mut impl Write) -> Result<()> {
    if format == Format::Binary {
        let micros = nanos(value, unit).div_euclid(1000);
        let value = i64::try_from(micros)
            .map_err(invalid)?
            .checked_sub(PG_EPOCH_MICROS)
            .ok_or_else(|| temporal_overflow("Timestamp is outside the PostgreSQL binary range"))?;
        write_bytes(output, &value.to_be_bytes())
    } else {
        let format = if environment.parameter("datestyle") == Some("iso8601") { TextDialect::Iso8601 } else { TextDialect::Postgres };
        write_bytes(output, timestamp_text(value, unit, timezone.filter(|_| zoned), format)?.as_bytes())
    }
}

/// Refuses an integer outside the width of the PostgreSQL integer type it is written as, in either format.
pub fn integer_in_range(ty: PgType, integer: i128) -> Result<()> {
    let fits = match ty {
        PgType::Int2 => i16::try_from(integer).is_ok(),
        PgType::Int4 => i32::try_from(integer).is_ok(),
        _ => i64::try_from(integer).is_ok(),
    };
    if fits { return Ok(()); }
    Err(Anomaly::from_code(
        INTEGER_OUT_OF_RANGE,
        format!("{} out of range: {integer}", ty.format_name()),
    ))
}

fn integer_bytes(ty: PgType, format: Format, integer: i128) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    write_integer(ty, format, integer, &mut output)?;
    Ok(output)
}

fn write_integer(ty: PgType, format: Format, integer: i128, output: &mut impl Write) -> Result<()> {
    integer_in_range(ty, integer)?;
    if format == Format::Text { return write!(output, "{integer}").map_err(write_error); }
    match ty {
        PgType::Int2 => write_bytes(output, &(integer as i16).to_be_bytes()),
        PgType::Int4 => write_bytes(output, &(integer as i32).to_be_bytes()),
        _ => write_bytes(output, &(integer as i64).to_be_bytes()),
    }
}

fn date_binary(days: i64) -> Result<[u8; 4]> {
    let pg_days = days
        .checked_sub(i64::from(PG_EPOCH_DAYS))
        .and_then(|d| i32::try_from(d).ok())
        .ok_or_else(|| Anomaly::from_code(DATE_OUT_OF_RANGE, "Date is outside the PostgreSQL binary date range"))?;
    Ok(pg_days.to_be_bytes())
}

fn time_binary(value: i128) -> Result<[u8; 8]> {
    Ok(i64::try_from(value / 1000).map_err(invalid)?.to_be_bytes())
}

fn write_range(lower: i64, upper: i64, output: &mut impl Write) -> Result<()> {
    let bound = |value: i64, absent| {
        if value == absent {
            Ok(String::new())
        } else {
            timestamp_text(value, TimeUnit::Microsecond, Some("UTC"), TextDialect::Postgres)
        }
    };
    let lower = bound(lower, i64::MIN)?;
    let upper = bound(upper, i64::MAX)?;
    write!(output, "[{lower},{upper})").map_err(write_error)
}

pub(super) fn write_bytes(output: &mut impl Write, bytes: &[u8]) -> Result<()> {
    output.write_all(bytes).map_err(write_error)
}

fn write_error(error: io::Error) -> Anomaly {
    match error.downcast::<Anomaly>() {
        Ok(anomaly) => anomaly,
        Err(error) => invalid(error),
    }
}

fn write_json(output: &mut impl Write, value: &impl serde::Serialize) -> Result<()> {
    serde_json::to_writer(output, value).map_err(|error| write_error(error.into()))
}

fn array_write(ty: PgType, format: Format, value: &Value, env: &SessionEnvironment) -> Result<Vec<u8>> {
    let values = match value { Value::List(_) | Value::FixedSizeList(_) => value.list_view().unwrap(), _ => return Err(incompatible(ty, value)) };
    array_payload(ty, format, values.iter(), |element, value| {
        match value.as_ref() {
            Value::Null | Value::Undefined => Ok(ArrayElement::Null),
            Value::F32(value) if element == PgType::Float4 => Ok(ArrayElement::Float4(*value)),
            Value::F64(value) if element == PgType::Float8 => Ok(ArrayElement::Float8(*value)),
            value => encode_value(element, format, value, env).map(ArrayElement::Encoded),
        }
    })
}

enum ArrayElement<'a> {
    Null,
    Integer(i128),
    Float4(f32),
    Float8(f64),
    Text(&'a str),
    Encoded(Vec<u8>),
}

fn array_element_type(ty: PgType) -> PgType {
    PgType::from_oid(ty.descriptor().element_oid.expect("array type has an element OID"))
        .expect("known element type")
}

fn array_payload<'a, T>(
    ty: PgType,
    format: Format,
    cells: impl ExactSizeIterator<Item = T>,
    encode: impl FnMut(PgType, T) -> Result<ArrayElement<'a>>,
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let has_nulls = write_array_payload(ty, format, cells, false, encode, &mut output)?;
    if format == Format::Binary && has_nulls && matches!(ty, PgType::Float4s | PgType::Float8s) {
        output[4..8].copy_from_slice(&1i32.to_be_bytes());
    }
    Ok(output)
}

fn write_array_payload<'a, T>(
    ty: PgType,
    format: Format,
    cells: impl ExactSizeIterator<Item = T>,
    has_nulls: bool,
    mut encode: impl FnMut(PgType, T) -> Result<ArrayElement<'a>>,
    output: &mut impl Write,
) -> Result<bool> {
    let element = array_element_type(ty);
    let floats = matches!(ty, PgType::Float4s | PgType::Float8s);
    let binary = format == Format::Binary;
    if binary {
        if floats && cells.len() == 0 {
            for field in [0, 0, element.descriptor().oid] {
                write_bytes(output, &field.to_be_bytes())?;
            }
            return Ok(false);
        }
        let len = i32::try_from(cells.len()).map_err(invalid)?;
        for field in [1, i32::from(floats && has_nulls), element.descriptor().oid, len, 1] {
            write_bytes(output, &field.to_be_bytes())?;
        }
    } else {
        write_bytes(output, b"{")?;
    }

    let mut saw_null = false;
    let mut float_scratch = String::new();
    for (index, cell) in cells.enumerate() {
        if !binary && index != 0 {
            write_bytes(output, b",")?;
        }
        match (format, encode(element, cell)?) {
            (Format::Binary, ArrayElement::Null) => {
                if !floats && ty != PgType::Texts {
                    return Err(invalid("Integer binary arrays do not support null elements"));
                }
                saw_null = true;
                write_bytes(output, &(-1i32).to_be_bytes())?;
            }
            (Format::Text, ArrayElement::Null) => write_bytes(output, b"NULL")?,
            (format, ArrayElement::Integer(value)) => {
                integer_in_range(element, value)?;
                match format {
                    Format::Binary if element == PgType::Int4 => write_binary_array_element(output, &(value as i32).to_be_bytes())?,
                    Format::Binary => write_binary_array_element(output, &(value as i64).to_be_bytes())?,
                    Format::Text => write!(output, "{value}").map_err(write_error)?,
                }
            }
            (Format::Binary, ArrayElement::Float4(value)) => {
                write_binary_array_element(output, &value.to_be_bytes())?;
            }
            (Format::Binary, ArrayElement::Float8(value)) => {
                write_binary_array_element(output, &value.to_be_bytes())?;
            }
            (Format::Text, ArrayElement::Float4(value)) => {
                float_scratch.clear();
                rtdb_value::float_text::write_java_float(&mut float_scratch, f64::from(value), Some(value));
                write_bytes(output, float_scratch.as_bytes())?;
            }
            (Format::Text, ArrayElement::Float8(value)) => {
                float_scratch.clear();
                rtdb_value::float_text::write_java_float(&mut float_scratch, value, None);
                write_bytes(output, float_scratch.as_bytes())?;
            }
            (Format::Binary, ArrayElement::Text(text)) => {
                write_binary_array_element(output, text.as_bytes())?;
            }
            (Format::Text, ArrayElement::Text(text)) => write_quoted_array_text(output, text)?,
            (Format::Binary, ArrayElement::Encoded(bytes)) => write_binary_array_element(output, &bytes)?,
            (Format::Text, ArrayElement::Encoded(bytes)) => {
                let text = std::str::from_utf8(&bytes).map_err(invalid)?;
                if ty == PgType::Texts {
                    write_quoted_array_text(output, text)?;
                } else {
                    write_bytes(output, text.as_bytes())?;
                }
            }
        }
    }
    if !binary {
        write_bytes(output, b"}")?;
    }
    Ok(saw_null)
}

fn write_binary_array_element(output: &mut impl Write, bytes: &[u8]) -> Result<()> {
    write_bytes(output, &i32::try_from(bytes.len()).map_err(invalid)?.to_be_bytes())?;
    write_bytes(output, bytes)
}

fn write_quoted_array_text(output: &mut impl Write, text: &str) -> Result<()> {
    write_bytes(output, b"\"")?;
    let bytes = text.as_bytes();
    let mut start = 0;
    for (index, byte) in bytes.iter().enumerate() {
        if matches!(*byte, b'\\' | b'"') {
            write_bytes(output, &bytes[start..index])?;
            write_bytes(output, b"\\")?;
            start = index;
        }
    }
    write_bytes(output, &bytes[start..])?;
    write_bytes(output, b"\"")
}

fn interval_parts(value: &Value) -> Result<(i32, i32, i64)> {
    rtdb_value::temporal_text::interval_parts(value).ok_or_else(|| incompatible(PgType::Interval, value))
}
fn decimal_text(value: &rtdb_value::decimal_text::DecimalValue) -> String { rtdb_value::decimal_text::decimal_text(value) }
fn float_text(value: f64, single: Option<f32>) -> String {
    single.map_or_else(|| rtdb_value::float_text::java_f64_text(value), rtdb_value::float_text::java_f32_text)
}
fn unsupported(ty: PgType, operation: &str) -> Anomaly { Anomaly::from_code(UNSUPPORTED_VALUE_OPERATION, format!("{} has no {operation}", ty.descriptor().name)) }
fn incompatible(ty: PgType, value: &Value) -> Anomaly { Anomaly::from_code(INCOMPATIBLE_VALUE, format!("Cannot serialize {:?} as {}", value.logical_type(), ty.descriptor().name)) }

fn json(value: &Value, ld: bool, output: &mut String, depth: usize) -> Result<()> {
    if depth > 128 { return Err(size_error()); }
    match value {
        Value::Null | Value::Undefined => output.push_str("null"), Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::I8(value) => output.push_str(&value.to_string()), Value::I16(value) => output.push_str(&value.to_string()), Value::I32(value) => output.push_str(&value.to_string()), Value::I64(value) => output.push_str(&value.to_string()),
        Value::U8(value) => output.push_str(&value.to_string()), Value::U16(value) => output.push_str(&value.to_string()), Value::U32(value) => output.push_str(&value.to_string()), Value::U64(value) => output.push_str(&value.to_string()),
        Value::F32(value) => { if !value.is_finite() { return Err(invalid("JSON cannot encode a non-finite number")); } output.push_str(&float_text(f64::from(*value), Some(*value))); },
        Value::F64(value) => { if !value.is_finite() { return Err(invalid("JSON cannot encode a non-finite number")); } output.push_str(&float_text(*value, None)); },
        Value::Decimal(value) => { let text = decimal_text(value); if ld { tagged_json("xt:decimal", &text, output)?; } else { output.push_str(&text); } },
        Value::Utf8(value) => json_string(value, output)?,
        Value::Struct(fields) => {
            output.push('{');
            for (index, (key, value)) in fields.iter().filter(|(_, value)| !is_absent(value)).enumerate() { if index != 0 { output.push(','); } json_string(key, output)?; output.push(':'); json(value, ld, output, depth + 1)?; }
            output.push('}');
        },
        Value::Map { entries, .. } => { output.push('{'); for (index, (key, value)) in entries.iter().enumerate() { if index != 0 { output.push(','); } json_string(&display_key(key)?, output)?; output.push(':'); json(value, ld, output, depth + 1)?; } output.push('}'); },
        Value::List(_) | Value::FixedSizeList(_) | Value::Set(_) => { let values = value.list_view().unwrap(); let set = ld && matches!(value, Value::Set(_)); if set { output.push_str("{\"@type\":\"xt:set\",\"@value\":"); } output.push('['); for (index, value) in values.iter().enumerate() { if index != 0 { output.push(','); } json(value.as_ref(), ld, output, depth + 1)?; } output.push(']'); if set { output.push('}'); } },
        Value::Transit(bytes) => { let error = rtdb_format::transit::decode_anomaly(bytes)?; output.push_str(&String::from_utf8(encode_error(&error, if ld { PgType::JsonLd } else { PgType::Json })?).map_err(invalid)?); },
        value => { let (tag, text) = scalar_text(value)?; if ld { tagged_json(tag, &text, output)?; } else { let text = if matches!(value, Value::Timestamp { timezone: Some(_), .. }) { text.split('[').next().unwrap_or(&text) } else { &text }; json_string(text, output)?; } },
    }
    Ok(())
}
fn json_string(value: &str, output: &mut String) -> Result<()> { output.push_str(&serde_json::to_string(value).map_err(invalid)?); Ok(()) }
fn tagged_json(tag: &str, text: &str, output: &mut String) -> Result<()> { output.push_str("{\"@type\":"); json_string(tag, output)?; output.push_str(",\"@value\":"); json_string(text, output)?; output.push('}'); Ok(()) }
fn scalar_text(value: &Value) -> Result<(&'static str, String)> {
    Ok(match value {
        Value::Keyword(value) => ("xt:keyword", value.as_str().into()), Value::Uuid(value) => ("xt:uuid", uuid::Uuid::from_bytes(*value).to_string()),
        Value::DateDay(days) => ("xt:date", date_text(i64::from(*days))?), Value::DateMilli(value) => ("xt:date", date_text(value.div_euclid(rtdb_value::calendar::MILLIS_PER_DAY))?),
        Value::Time { value, unit, .. } => ("xt:time", time_text(nanos(*value, *unit), false)?),
        Value::Timestamp { value, unit, timezone } => (if timezone.is_some() { "xt:timestamptz" } else { "xt:timestamp" }, timestamp_text(*value, *unit, timezone.as_deref(), TextDialect::Iso8601)?),
        Value::Duration { value, unit } => ("xt:duration", duration_text(nanos(*value, *unit))),
        value @ (Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. } | Value::IntervalMonthDayMicro { .. } | Value::IntervalMonthDayNano { .. }) => { let (months, days, nanos) = interval_parts(value)?; ("xt:interval", interval_text(months, days, nanos)) },
        _ => return Err(Anomaly::from_code(JSON_ENCODE, "Value has no pinned JSON representation")),
    })
}
fn display_key(value: &Value) -> Result<String> { match value { Value::Utf8(value) => Ok(value.clone()), Value::Keyword(value) => Ok(value.as_str().into()), Value::Null => Ok("null".into()), Value::Bool(value) => Ok(value.to_string()), value => rtdb_value::numeric::integer(value).map(|value| value.to_string()).map(Ok).unwrap_or_else(|| scalar_text(value).map(|(_, text)| text)) } }

/// Converts an admitted cell to Transit using the caller's allocation reservation.
pub fn to_transit(value: &Value) -> Result<TransitValue> {
    if value.has_calendar_object() { return Err(invalid("PostgreSQL output requires admitted calendar values")); }
    rtdb_format::transit::value_to_transit(&without_absent_fields(value)).map_err(translate_output_error)
}

/// The reference reads a struct row as a map of its non-null fields, so a null field is absent from rendered output.
fn is_absent(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

fn without_absent_fields(value: &Value) -> std::borrow::Cow<'_, Value> {
    use std::borrow::Cow;
    match value {
        Value::Struct(fields) => Cow::Owned(Value::Struct(fields.iter().filter(|(_, value)| !is_absent(value)).map(|(key, value)| (key.clone(), without_absent_fields(value).into_owned())).collect())),
        Value::List(_) | Value::Set(_) | Value::FixedSizeList(_) if contains_struct(value) => {
            let values: Vec<Value> = value.list_view().unwrap().iter().map(|value| without_absent_fields(value.as_ref()).into_owned()).collect();
            Cow::Owned(match value { Value::List(_) => Value::list(values), Value::Set(_) => Value::Set(values), _ => Value::FixedSizeList(values.into()) })
        }
        Value::Map { entries, sorted } if entries.iter().any(|(_, value)| contains_struct(value)) =>
            Cow::Owned(Value::Map { entries: entries.iter().map(|(key, value)| (key.clone(), without_absent_fields(value).into_owned())).collect(), sorted: *sorted }),
        value => Cow::Borrowed(value),
    }
}

fn contains_struct(value: &Value) -> bool {
    match value {
        Value::Struct(_) => true,
        Value::Set(values) => values.iter().any(contains_struct),
        Value::List(values) | Value::FixedSizeList(values) => matches!(values.view(), rtdb_value::list_value::ListView::Values(values) if values.iter().any(contains_struct)),
        Value::Map { entries, .. } => entries.iter().any(|(_, value)| contains_struct(value)),
        _ => false,
    }
}

fn time_text(value: i128, force_seconds: bool) -> Result<String> {
    rtdb_value::temporal_text::time_text(value, force_seconds).map_err(translate_output_error)
}

fn timestamp_text(value: i64, unit: TimeUnit, timezone: Option<&str>, dialect: TextDialect) -> Result<String> {
    rtdb_value::temporal_text::timestamp_with_dialect(value, unit, timezone, dialect).map_err(translate_output_error)
}

fn translate_output_error(error: Anomaly) -> Anomaly {
    match error.code.as_str() {
        "rtdb.format/temporal-text" => invalid(error.message.as_deref().unwrap_or(&error.code)),
        "rtdb.format/transit-value-depth" => size_error(),
        _ => error,
    }
}

fn write_json_error(error: &Anomaly, ld: bool, output: &mut impl Write) -> Result<()> {
    use rtdb_format::diagnostics;
    if ld {
        write_json(output, &diagnostics::json_ld(error).map_err(invalid)?)
    } else {
        write_json(output, &diagnostics::JsonAnomaly::from(error))
    }
}

pub fn encode_error(error: &Anomaly, format: PgType) -> Result<Vec<u8>> {
    use rtdb_format::transit;
    if format == PgType::Transit {
        return transit::encode_json(&transit::decode_msgpack(&transit::encode_anomaly(error)?)?);
    }
    let mut output = Vec::new();
    write_json_error(error, format == PgType::JsonLd, &mut output)?;
    Ok(output)
}
