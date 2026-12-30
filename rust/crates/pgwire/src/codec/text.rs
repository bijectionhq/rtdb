use rtdb_storage_encoding::ordered::StructFields;
use std::{borrow::Cow, collections::BTreeMap};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{decimal_text::DecimalValue, logical::{IntervalUnit, ScalarType, TimeUnit}, period_relation::Period, value::Value}};
use rtdb_storage_encoding::temporal_text::iso_interval;
use super::{arrays::visit_array, PgType, errors::iso_refused};

mod column;
pub use column::{read_text_column, tstzrange_field};
pub(crate) mod float_array;
mod json_input;
use json_input::read_json;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_step;
#[path = "text_w46_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_w46_step;
use text_w46_step::{ArrayInput, Input, Number, Plain, Temporal, Unsupported, json_tag_type};
use text_step::{Escaped, FloatWord, IntervalShape};

type TextReader = fn(&str) -> Result<Value>;

/// The caller covers decoding allocations and the returned value with its own reservation.
/// Unknown OIDs remain UTF-8 strings.
pub fn read_text(oid: u32, text: &str) -> Result<Value> {
    match text_value_reader(oid) {
        Some(read) => read(text),
        None => Ok(Value::Utf8(text.to_owned())),
    }
}

/// Returns no reader when the input text is the UTF-8 value.
pub fn text_value_reader(oid: u32) -> Option<fn(&str) -> Result<Value>> {
    reader(PgType::from_oid(i32::try_from(oid).ok()?)?)
}

pub(crate) fn read_typed(ty: PgType, text: &str) -> Result<Value> {
    match reader(ty) {
        Some(read) => read(text),
        None => Ok(Value::Utf8(text.to_owned())),
    }
}

fn reader(ty: PgType) -> Option<TextReader> {
    Some(match text_w46_step::reader_for(ty) {
        Input::Number(kind) => number_reader(kind),
        Input::Temporal(kind) => time_reader(kind),
        Input::Plain(kind) => plain_reader(kind),
        Input::ArrayInput(kind) => array_reader(kind),
        Input::Unsupported(kind) => unread_type(kind),
        Input::Utf8 => return None,
    })
}

fn number_reader(kind: Number) -> TextReader {
    match kind {
        Number::Int2 => |text| text.parse().map(Value::I16).map_err(invalid),
        Number::Int4 => |text| text.parse().map(Value::I32).map_err(invalid),
        Number::Int8 => |text| text.parse().map(Value::I64).map_err(invalid),
        Number::Float4 => |text| float32(text).map(Value::F32),
        Number::Float8 => |text| float(text).map(Value::F64),
        Number::Numeric => decimal,
    }
}

fn time_reader(kind: Temporal) -> TextReader {
    match kind {
        Temporal::Date => read_date,
        Temporal::Time => read_time,
        Temporal::Timestamp => |text| Value::timestamp(local_timestamp_micros(text)?, TimeUnit::Microsecond, None),
        Temporal::TimestampTz => timestamp,
        Temporal::Interval => read_interval,
        Temporal::Duration => |text| Ok(Value::Duration { value: iso_interval::duration_micros(text).map_err(iso_refused)?, unit: TimeUnit::Microsecond }),
        Temporal::TsTzRange => read_period,
    }
}

fn plain_reader(kind: Plain) -> TextReader {
    match kind {
        Plain::Bool => |text| parse_boolean(text).map(Value::Bool),
        Plain::Bytes => |text| bytea(text).map(|bytes| Value::Binary(bytes.into_owned())),
        Plain::Uuid => |text| parse_uuid(text).map(Value::Uuid),
        Plain::Json => read_json,
    }
}

fn array_reader(kind: ArrayInput) -> TextReader {
    match kind {
        ArrayInput::Int4s => |text| read_value_array(PgType::Int4, text),
        ArrayInput::Int8s => |text| read_value_array(PgType::Int8, text),
        ArrayInput::Texts => |text| read_value_array(PgType::Text, text),
        ArrayInput::Float4s => |text| float_array::read_value(PgType::Float4s, super::Format::Text, text.as_bytes()),
        ArrayInput::Float8s => |text| float_array::read_value(PgType::Float8s, super::Format::Text, text.as_bytes()),
    }
}

fn unread_type(kind: Unsupported) -> TextReader {
    match kind {
        Unsupported::Oid => |_| Err(unsupported_text_type(PgType::Oid)),
        Unsupported::RegClass => |_| Err(unsupported_text_type(PgType::RegClass)),
        Unsupported::RegProc => |_| Err(unsupported_text_type(PgType::RegProc)),
        Unsupported::Transit => |_| Err(unsupported_text_type(PgType::Transit)),
    }
}

fn read_date(text: &str) -> Result<Value> {
    Ok(Value::calendar_date(rtdb_storage_encoding::calendar::CivilDate::parse_iso(text)?, rtdb_storage_encoding::calendar::DateUnit::Day))
}

fn read_time(text: &str) -> Result<Value> {
    Ok(Value::Time { value: rtdb_storage_encoding::calendar::parse_iso_local_time(text)? as i64, unit: TimeUnit::Nanosecond, bit_width: 64 })
}

fn read_interval(text: &str) -> Result<Value> {
    let (months, days, nanoseconds) = iso_interval::parse(text).map_err(iso_refused)?;
    Ok(match text_step::interval_shape(days, nanoseconds, nanoseconds % 1000) {
        IntervalShape::Months => Value::IntervalYearMonth(months),
        IntervalShape::DayMicros => Value::IntervalMonthDayMicro { months, days, nanoseconds },
        IntervalShape::DayNanos => Value::IntervalMonthDayNano { months, days, nanoseconds },
    })
}

fn read_period(text: &str) -> Result<Value> {
    Ok(match read_tstzrange(text)? {
        Some(period) => Value::TimestampTzRange(period),
        None => Value::Null,
    })
}

fn read_value_array(element: PgType, text: &str) -> Result<Value> {
    let mut list = rtdb_storage_encoding::list_value::ListBuilder::with_capacity(0);
    visit_array(text, |value| {
        list.push(value.map_or(Ok(Value::Null), |text| read_typed(element, &text))?);
        Ok(())
    })?;
    Ok(Value::List(list.finish()))
}

fn unsupported_text_type(ty: PgType) -> Anomaly {
    let oid = ty.descriptor().oid;
    Anomaly::from_code(super::errors::UNSUPPORTED_TEXT_TYPE, format!("Pinned PgType has no text reader for OID {oid}"))
}

fn parse_boolean(text: &str) -> Result<bool> {
    text_step::boolean_word(text.trim().to_ascii_lowercase().as_bytes()).ok_or_else(|| invalid("Invalid PostgreSQL boolean"))
}

pub(crate) fn float32(text: &str) -> Result<f32> { parse_float(text) }
pub(crate) fn float(text: &str) -> Result<f64> { parse_float(text) }

fn parse_float<T>(text: &str) -> Result<T>
where
    T: num_traits::Float + Into<f64> + std::str::FromStr<Err = std::num::ParseFloatError>,
{
    let text = text.trim();
    let value = match text_step::float_word(text.as_bytes()) {
        FloatWord::Infinity => T::infinity(),
        FloatWord::NegativeInfinity => T::neg_infinity(),
        FloatWord::NotANumber => T::nan(),
        FloatWord::Digits => text.parse::<T>().map_err(invalid)?,
    };
    text_step::unless_lost(rtdb_storage_encoding::numeric::text_is_lost(text, value), value)
        .ok_or_else(|| super::errors::numeric_overflow("The value is outside the range of its floating-point type"))
}

fn decimal(text: &str) -> Result<Value> { super::numeric::parse(text)?.into_value() }

fn parse_decimal(text: &str) -> Result<DecimalValue> {
    super::numeric::parse(text)?.into_decimal()
}

pub(super) fn bytea(text: &str) -> Result<Cow<'_, [u8]>> {
    if let Some(hex) = text.strip_prefix("\\x") {
        return bytea_hex(hex).map(Cow::Owned);
    }
    let input = text.as_bytes();
    if !input.contains(&b'\\') { return Ok(Cow::Borrowed(input)); }
    bytea_escaped(input).map(Cow::Owned)
}

fn bytea_hex(hex: &str) -> Result<Vec<u8>> {
    let not_a_digit = || invalid("Invalid bytea hexadecimal digit");
    let mut bytes = Vec::with_capacity(hex.len() / 2);
    let mut input = hex.bytes();
    while let Some(high) = input.next() {
        if text_step::hex_space(high) { continue; }
        // A pair that begins with no digit is refused as such, also where it is cut short.
        text_step::hex_digit(high).ok_or_else(not_a_digit)?;
        let low = input.next().ok_or_else(|| invalid("Odd-length bytea hexadecimal value"))?;
        bytes.push(text_step::hex_pair(high, low).ok_or_else(not_a_digit)?);
    }
    Ok(bytes)
}

fn bytea_escaped(input: &[u8]) -> Result<Vec<u8>> {
    let mut bytes = Vec::with_capacity(input.len());
    let mut at = 0;
    loop {
        match text_step::escaped(input, at) {
            Escaped::End => return Ok(bytes),
            Escaped::Refused => return Err(invalid("Invalid bytea escape sequence")),
            Escaped::Byte { byte, next } => {
                bytes.push(byte);
                at = next;
            }
        }
    }
}

#[test]
fn text_routes_keep_native_widths_and_distinguish_unsupported_from_utf8() {
    assert_eq!(read_typed(PgType::Int2, "42").unwrap(), Value::I16(42));
    assert_eq!(read_typed(PgType::Int4, "42").unwrap(), Value::I32(42));
    assert_eq!(read_typed(PgType::Int8, "42").unwrap(), Value::I64(42));
    for ty in [PgType::Default, PgType::Null, PgType::Text, PgType::VarChar, PgType::Keyword] {
        assert_eq!(read_typed(ty, "42").unwrap(), Value::Utf8("42".to_owned()));
    }
    for ty in [PgType::Oid, PgType::RegClass, PgType::RegProc, PgType::Transit] {
        assert_eq!(read_typed(ty, "42").unwrap_err().code, super::errors::UNSUPPORTED_TEXT_TYPE);
    }
}

#[test]
fn json_text_tags_preserve_the_timestamp_zone_and_leave_other_tags_to_json() {
    assert_eq!(json_tag_type("xt:timestamp"), Some(PgType::Timestamp));
    assert_eq!(json_tag_type("xt:timestamptz"), Some(PgType::TimestampTz));
    assert_eq!(json_tag_type("xt:instant"), None);
    assert_eq!(json_tag_type("xt:uuid "), None);
}

#[test]
fn bytea_text_decode_accepts_postgres_forms_and_rejects_invalid_digits() {
    let memory = rtdb_budget::memory::MemoryBudget::new(1 << 20);
    for (text, expected) in [
        (r"a\000\\\377z", b"a\x00\\\xffz".as_slice()),
        ("\\x61 00\t5c\nFF\r7A", b"a\x00\\\xffz".as_slice()),
        ("", b"".as_slice()),
        (r"\x", b"".as_slice()),
    ] {
        let expected = Value::Binary(expected.to_vec());
        assert_eq!(read_text(17, text).unwrap(), expected);
        let (field, array, _charge) = super::decode_argument("bytes", PgType::Bytes, super::Format::Text, text.as_bytes(), &memory).unwrap();
        assert_eq!(rtdb_columnar::read_value(&field, array.as_ref(), 0).unwrap(), expected);
    }
    for text in [r"a\", r"\37", r"\400", r"\078", r"\q", r"\x+F", r"\x0 F", r"\x0"] {
        assert_eq!(read_text(17, text).unwrap_err().code.name, "rtdb.pg-codec/invalid-column-value", "{text:?}");
    }
}

pub(super) fn local_timestamp_micros(text: &str) -> Result<i64> {
    let (value, timezone) = rtdb_storage_encoding::sql_time::parse_sql_timestamp_micros(text)?;
    if timezone.is_some() { return Err(invalid("Invalid PostgreSQL local timestamp")); }
    Ok(value)
}

pub(super) fn zoned_timestamp_micros(text: &str) -> Result<(i64, String)> {
    let (value, zone) = rtdb_storage_encoding::sql_time::parse_sql_timestamp_micros(text)?;
    let zone = zone.ok_or_else(|| invalid("Zoned timestamp requires an offset or region"))?;
    Ok((value, rtdb_storage_encoding::zone::ZoneId::parse(&zone)?.to_string()))
}

fn timestamp(text: &str) -> Result<Value> {
    let (value, zone) = zoned_timestamp_micros(text)?;
    Ok(Value::instant(value, TimeUnit::Microsecond, zone))
}

pub(super) fn interval_type(days: i32, nanoseconds: i64) -> ScalarType {
    match text_step::interval_shape(days, nanoseconds, nanoseconds % 1000) {
        IntervalShape::DayNanos => ScalarType::Interval(IntervalUnit::MonthDayNano),
        IntervalShape::DayMicros => ScalarType::IntervalMonthDayMicro,
        IntervalShape::Months => ScalarType::Interval(IntervalUnit::YearMonth),
    }
}

pub(crate) fn read_array_argument(ty: PgType, text: &str) -> Result<arrow_array::ArrayRef> {
    use arrow_array::types::{Int32Type, Int64Type};

    match ty {
        PgType::Int4s => read_integer_array_argument::<Int32Type>(text),
        PgType::Int8s => read_integer_array_argument::<Int64Type>(text),
        PgType::Texts => read_text_column(ty.descriptor().oid as u32, 1, |_| Ok(Some(text)))?.ok_or_else(|| unsupported_text_type(ty)),
        _ => Err(unsupported_text_type(ty)),
    }
}

fn read_integer_array_argument<T: arrow_array::ArrowPrimitiveType>(text: &str) -> Result<arrow_array::ArrayRef>
where
    T::Native: std::str::FromStr,
    <T::Native as std::str::FromStr>::Err: std::fmt::Display,
{
    use arrow_array::PrimitiveArray;
    use arrow_buffer::NullBufferBuilder;
    use std::sync::Arc;

    let mut values = Vec::new();
    let mut validity = NullBufferBuilder::new(0);
    let mut first = None;
    visit_array(text, |item| {
        let value = item.map(|item| item.parse::<T::Native>().map_err(invalid)).transpose()?;
        if first.is_none() { first = value; }
        values.push(value.unwrap_or_default());
        validity.append(value.is_some());
        Ok(())
    })?;
    let validity = validity.finish();
    if let (Some(first), Some(validity)) = (first, &validity) {
        // The legacy dense-union collapse gathered index zero for masked slots, whose bytes are included in SQL argument IPC.
        for (index, value) in values.iter_mut().enumerate() {
            if validity.is_null(index) { *value = first; }
        }
    }
    super::array_argument(Arc::new(PrimitiveArray::<T>::new(values.into(), validity)))
}

/// The period that `text` writes, or `None` for `empty`, which is the text of a range that holds no instant.
///
/// A period holds its start and not its end, so it is `[from,to)`. An absent bound is an open end, which no instant reaches, so
/// both brackets say the same beside one. A range with other brackets, and one that does not start before it ends, is refused.
pub fn read_tstzrange(text: &str) -> Result<Option<Period>> {
    let text = text.trim_ascii();
    if text.eq_ignore_ascii_case("empty") { return Ok(None); }
    let shape = || invalid("A period is written [from,to), without a text for an open end");
    let (inner, from_held) = match text.strip_prefix('[') {
        Some(inner) => (inner, true),
        None => (text.strip_prefix('(').ok_or_else(shape)?, false),
    };
    let (inner, to_held) = match inner.strip_suffix(')') {
        Some(inner) => (inner, false),
        None => (inner.strip_suffix(']').ok_or_else(shape)?, true),
    };
    let (from, to) = inner.split_once(',').ok_or_else(shape)?;
    if !text_step::period_brackets(from_held, from.is_empty(), to_held, to.is_empty()) { return Err(shape()); }
    let bound = |text: &str| if text.is_empty() { Ok(None) } else { zoned_timestamp_micros(text).map(|(micros, _)| Some(micros)) };
    Period::new(bound(from)?, bound(to)?).map(Some).ok_or_else(|| invalid("A period must start before it ends"))
}

fn json_tag(kind: &str, raw: &str, read_set: impl FnOnce() -> Result<Value>) -> Result<Value> {
    if let Some(ty) = json_tag_type(kind) { return read_typed(ty, &json_text(raw)?); }
    match kind {
        "xt:long" => json_long(raw),
        "xt:double" => json_double(raw),
        "xt:decimal" => decimal(&json_text(raw)?),
        "xt:instant" => json_instant(raw),
        "xt:keyword" => Ok(Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name(json_text(raw)?))),
        "xt:set" => json_set(read_set()?),
        _ => Err(Anomaly::from_code(super::errors::UNSUPPORTED_JSON_LD_VALUE, format!("JSON-LD {kind} cannot be imported as a native document value"))),
    }
}

fn json_text(raw: &str) -> Result<String> {
    serde_json::from_str::<String>(raw).map_err(invalid)
}

fn json_long(raw: &str) -> Result<Value> {
    if let Ok(integer) = raw.parse::<i64>() { return Ok(Value::I64(integer)); }
    json_text(raw)?.parse().map(Value::I64).map_err(invalid)
}

fn json_double(raw: &str) -> Result<Value> {
    if let Ok(text) = json_text(raw) { float(&text).map(Value::F64) } else { float(raw).map(Value::F64) }
}

fn json_instant(raw: &str) -> Result<Value> {
    Ok(match timestamp(&json_text(raw)?)? {
        Value::Timestamp { value, unit, .. } => Value::instant(value, unit, "UTC"),
        other => other,
    })
}

fn json_set(members: Value) -> Result<Value> {
    let Value::List(values) = members else { return Err(invalid("JSON-LD set requires an array")); };
    Ok(Value::set(values.into_values()))
}

fn json_number(text: &str) -> Result<Value> {
    if let Ok(integer) = text.parse::<i64>() {
        Ok(Value::I64(integer))
    } else if text_step::json_decimal(text.contains(['.', 'e', 'E']), text.trim_start_matches('-').len()) {
        decimal(text)
    } else {
        Ok(Value::F64(float(text)?))
    }
}

pub(super) fn parse_uuid(text: &str) -> Result<[u8; 16]> {
    Ok(*uuid::Uuid::parse_str(text).map_err(invalid)?.as_bytes())
}

fn invalid(error: impl std::fmt::Display) -> Anomaly { Anomaly::from_code(rtdb_value::errors::INVALID_COLUMN_VALUE, error.to_string()) }
