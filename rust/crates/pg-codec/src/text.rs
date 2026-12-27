use rtdb_value::ordered::StructFields;
use std::{borrow::Cow, collections::BTreeMap};
use rtdb_value::{array_text::visit_array, error::{Anomaly, Result}, decimal_text::DecimalValue, logical::{IntervalUnit, ScalarType, TimeUnit}, period_relation::Period, value::Value};
use rtdb_value::temporal_text::iso_interval;
use crate::{PgType, errors::iso_refused};

mod column;
pub use column::{read_text_column, tstzrange_field};
mod json_input;
use json_input::read_json;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod text_step;
use text_step::{Escaped, FloatWord, IntervalShape, OidFamily};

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
    match text_step::oid_family(oid) {
        OidFamily::Number => number_reader(oid),
        OidFamily::Time => time_reader(oid),
        OidFamily::Plain => plain_reader(oid),
        OidFamily::Array => array_reader(oid),
        OidFamily::Unread => unread_type(oid),
        OidFamily::Text => None,
    }
}

fn number_reader(oid: u32) -> Option<TextReader> {
    Some(match oid {
        21 => |text| text.parse().map(Value::I16).map_err(invalid),
        23 => |text| text.parse().map(Value::I32).map_err(invalid),
        20 => |text| text.parse().map(Value::I64).map_err(invalid),
        700 => |text| float32(text).map(Value::F32),
        701 => |text| float(text).map(Value::F64),
        1700 => decimal,
        _ => return None,
    })
}

fn time_reader(oid: u32) -> Option<TextReader> {
    Some(match oid {
        1082 => read_date,
        1083 => read_time,
        1114 => |text| Value::timestamp(local_timestamp_micros(text)?, TimeUnit::Microsecond, None),
        1184 => timestamp,
        1186 => read_interval,
        11112 => |text| Ok(Value::Duration { value: iso_interval::duration_micros(text).map_err(iso_refused)?, unit: TimeUnit::Microsecond }),
        3910 => read_period,
        _ => return None,
    })
}

fn plain_reader(oid: u32) -> Option<TextReader> {
    Some(match oid {
        16 => |text| parse_boolean(text).map(Value::Bool),
        17 => |text| bytea(text).map(|bytes| Value::Binary(bytes.into_owned())),
        2950 => |text| parse_uuid(text).map(Value::Uuid),
        114 | 3802 => read_json,
        _ => return None,
    })
}

fn array_reader(oid: u32) -> Option<TextReader> {
    Some(match oid {
        1007 => |text| read_value_array(23, text),
        1016 => |text| read_value_array(20, text),
        1009 => |text| read_value_array(25, text),
        _ => return None,
    })
}

fn unread_type(oid: u32) -> Option<TextReader> {
    Some(match oid {
        26 => |_| Err(unsupported_text_type(26)),
        2205 => |_| Err(unsupported_text_type(2205)),
        24 => |_| Err(unsupported_text_type(24)),
        16384 => |_| Err(unsupported_text_type(16384)),
        _ => return None,
    })
}

fn read_date(text: &str) -> Result<Value> {
    Ok(Value::calendar_date(rtdb_value::calendar::CivilDate::parse_iso(text)?, rtdb_value::calendar::DateUnit::Day))
}

fn read_time(text: &str) -> Result<Value> {
    Ok(Value::Time { value: rtdb_value::calendar::parse_iso_local_time(text)? as i64, unit: TimeUnit::Nanosecond, bit_width: 64 })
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

fn read_value_array(element: u32, text: &str) -> Result<Value> {
    let mut list = rtdb_value::list_value::ListBuilder::with_capacity(0);
    visit_array(text, |value| {
        list.push(value.map_or(Ok(Value::Null), |text| read_text(element, &text))?);
        Ok(())
    })?;
    Ok(Value::List(list.finish()))
}

fn unsupported_text_type(oid: u32) -> Anomaly {
    Anomaly::from_code(crate::errors::UNSUPPORTED_TEXT_TYPE, format!("Pinned PgType has no text reader for OID {oid}"))
}

fn parse_boolean(text: &str) -> Result<bool> {
    text_step::boolean_word(text.trim().to_ascii_lowercase().as_bytes()).ok_or_else(|| invalid("Invalid PostgreSQL boolean"))
}

pub(crate) fn float32(text: &str) -> Result<f32> {
    match text_step::float_word(text.as_bytes()) {
        FloatWord::Infinity => Ok(f32::INFINITY),
        FloatWord::NegativeInfinity => Ok(f32::NEG_INFINITY),
        FloatWord::NotANumber => Ok(f32::NAN),
        FloatWord::Digits => text.parse().map_err(invalid),
    }
}

pub(crate) fn float(text: &str) -> Result<f64> {
    match text_step::float_word(text.as_bytes()) {
        FloatWord::Infinity => Ok(f64::INFINITY),
        FloatWord::NegativeInfinity => Ok(f64::NEG_INFINITY),
        FloatWord::NotANumber => Ok(f64::NAN),
        FloatWord::Digits => text.parse().map_err(invalid),
    }
}

fn decimal(text: &str) -> Result<Value> { crate::numeric::parse(text)?.into_value() }

fn parse_decimal(text: &str) -> Result<DecimalValue> {
    crate::numeric::parse(text)?.into_decimal()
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
        let (field, array, _charge) = crate::decode_argument("bytes", PgType::Bytes, crate::Format::Text, text.as_bytes(), &memory).unwrap();
        assert_eq!(rtdb_columnar::read_value(&field, array.as_ref(), 0).unwrap(), expected);
    }
    for text in [r"a\", r"\37", r"\400", r"\078", r"\q", r"\x+F", r"\x0 F", r"\x0"] {
        assert_eq!(read_text(17, text).unwrap_err().code.name, "rtdb.pg-codec/invalid-column-value", "{text:?}");
    }
}

pub(super) fn local_timestamp_micros(text: &str) -> Result<i64> {
    let (value, timezone) = rtdb_value::sql_time::parse_sql_timestamp_micros(text)?;
    if timezone.is_some() { return Err(invalid("Invalid PostgreSQL local timestamp")); }
    Ok(value)
}

pub(super) fn zoned_timestamp_micros(text: &str) -> Result<(i64, String)> {
    let (value, zone) = rtdb_value::sql_time::parse_sql_timestamp_micros(text)?;
    let zone = zone.ok_or_else(|| invalid("Zoned timestamp requires an offset or region"))?;
    Ok((value, rtdb_value::zone::ZoneId::parse(&zone)?.to_string()))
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
        PgType::Texts => read_text_column(1009, 1, |_| Ok(Some(text)))?.ok_or_else(|| unsupported_text_type(1009)),
        _ => Err(unsupported_text_type(ty.descriptor().oid as u32)),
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
    crate::array_argument(Arc::new(PrimitiveArray::<T>::new(values.into(), validity)))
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
    if let Some(oid) = json_tag_oid(kind) { return read_text(oid, &json_text(raw)?); }
    match kind {
        "xt:long" => json_long(raw),
        "xt:double" => json_double(raw),
        "xt:decimal" => decimal(&json_text(raw)?),
        "xt:instant" => json_instant(raw),
        "xt:keyword" => Ok(Value::Keyword(rtdb_value::id::Keyword::from_name(json_text(raw)?))),
        "xt:set" => json_set(read_set()?),
        _ => Err(Anomaly::from_code(crate::errors::UNSUPPORTED_JSON_LD_VALUE, format!("JSON-LD {kind} cannot be imported as a native document value"))),
    }
}

/// The type whose text a tagged JSON string is.
fn json_tag_oid(kind: &str) -> Option<u32> {
    Some(match kind {
        "xt:timestamptz" => 1184,
        "xt:timestamp" => 1114,
        "xt:date" => 1082,
        "xt:time" => 1083,
        "xt:duration" => 11112,
        "xt:interval" => 1186,
        "xt:uuid" => 2950,
        _ => return None,
    })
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
