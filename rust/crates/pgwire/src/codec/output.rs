#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use std::collections::BTreeMap;
use std::io::Write;
use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_storage_encoding::temporal_text::{
    TextDialect, date as date_text, format_iso_duration as duration_text, interval as interval_text,
    nanos,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::TimeUnit, period_relation::Period, value::Value}};
use super::{
    EncodedValue, PgType,
    codec_step,
    wire::{Format, write_bytes, write_error},
    errors::{
        DATE_OUT_OF_RANGE, INCOMPATIBLE_VALUE, INTEGER_OUT_OF_RANGE, JSON_ENCODE,
        UNSUPPORTED_VALUE_OPERATION, invalid, size_error, temporal_overflow,
    },
};

#[path = "output_w29_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod output_w29_step;
use output_w29_step::{IntegerCell, NullCell};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow;
mod temporal;
pub(super) use temporal::TemporalText;
pub(super) use arrow::{TemporalTags, decimal_display, temporal_text};
pub(crate) use arrow::{PrimitiveColumn, PrimitivePayload};
pub use arrow::{ArrowWrite, CellEncoder, CellScratch, encode_arrow, write_arrow_cell};

#[derive(Debug, Default)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
    pub fn fallback_for(setting: Option<&str>) -> PgType {
        match setting {
            Some(s) if s.eq_ignore_ascii_case("json-ld") || s.eq_ignore_ascii_case("json_ld") => PgType::JsonLd,
            Some(s) if s.eq_ignore_ascii_case("transit") => PgType::Transit,
            _ => PgType::Json,
        }
    }
}

/// Null and undefined produce no payload; other values retain their serialization reservation in the result.
pub fn encode(ty: PgType, format: Format, value: &Value, environment: &SessionEnvironment, memory: &Arc<MemoryBudget>) -> Result<Option<EncodedValue>> {
    if matches!(value, Value::Null | Value::Undefined) { return Ok(None); }
    let mut bound = value.retained_bytes()?.checked_mul(32).and_then(|n| n.checked_add(8192)).ok_or_else(size_error)?;
    if ty == PgType::Numeric && format == Format::Binary {
        if let Value::Decimal(value) = value { bound = bound.checked_add(super::binary::numeric_allocation_bound(&value.unscaled, value.scale)?).ok_or_else(size_error)?; }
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
    match ty {
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Float4 | PgType::Float8 | PgType::Numeric
        | PgType::Oid | PgType::RegClass | PgType::RegProc => number_payload(ty, format, value),
        PgType::Timestamp | PgType::TimestampTz | PgType::Date | PgType::Time | PgType::Interval | PgType::Duration
        | PgType::TsTzRange => temporal_payload(ty, format, value, environment),
        PgType::Bool | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword | PgType::Bytes | PgType::Uuid =>
            plain_payload(ty, format, value),
        PgType::Int4s | PgType::Int8s | PgType::Texts | PgType::Float4s | PgType::Float8s => array_write(ty, format, value),
        PgType::Json | PgType::JsonLd => { let mut output = String::new(); json(value, ty == PgType::JsonLd, &mut output, 0)?; Ok(output.into_bytes()) }
        PgType::Transit | PgType::Jsonb | PgType::Default => Err(unsupported(ty, "writer")),
    }
}

fn number_payload(ty: PgType, format: Format, value: &Value) -> Result<Vec<u8>> {
    match ty {
        PgType::Float4 => float4_payload(format, value),
        PgType::Float8 => float8_payload(format, value),
        PgType::Numeric => numeric_payload(format, value),
        PgType::Oid | PgType::RegClass | PgType::RegProc => object_payload(ty, value),
        _ => integer_bytes(ty, format, rtdb_storage_encoding::numeric::integer(value).ok_or_else(|| incompatible(ty, value))?),
    }
}

fn float4_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let number = match value {
        Value::F32(number) => *number,
        value => rtdb_storage_encoding::numeric::real(value).ok_or_else(|| incompatible(PgType::Float4, value))?,
    };
    Ok(match format {
        Format::Binary => number.to_be_bytes().to_vec(),
        Format::Text => rtdb_scalar::float_text::java_f32_text(number).into_bytes(),
    })
}

fn float8_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let number = rtdb_storage_encoding::numeric::number(value).ok_or_else(|| incompatible(PgType::Float8, value))?;
    Ok(match format {
        Format::Binary => number.to_be_bytes().to_vec(),
        Format::Text => rtdb_scalar::float_text::java_f64_text(number).into_bytes(),
    })
}

fn numeric_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let Value::Decimal(decimal) = value else { return Err(incompatible(PgType::Numeric, value)); };
    match format {
        Format::Binary => super::binary::numeric_write(&decimal.unscaled, decimal.scale),
        Format::Text => Ok(decimal_text(decimal).into_bytes()),
    }
}

fn object_payload(ty: PgType, value: &Value) -> Result<Vec<u8>> {
    match value {
        Value::Oid(value) | Value::RegClass(value) | Value::RegProc(value) | Value::I32(value) => Ok((*value as u32).to_string().into_bytes()),
        _ => Err(incompatible(ty, value)),
    }
}

fn temporal_payload(ty: PgType, format: Format, value: &Value, environment: &SessionEnvironment) -> Result<Vec<u8>> {
    match ty {
        PgType::Date => date_payload(format, value),
        PgType::Time => time_payload(format, value),
        PgType::Interval => { let (months, days, nanos) = interval_parts(value)?; Ok(interval_text(months, days, nanos / 1000 * 1000).into_bytes()) }
        PgType::Duration => duration_payload(format, value),
        PgType::TsTzRange => range_payload(value),
        _ => {
            let Value::Timestamp { value, unit, timezone, .. } = value else { return Err(incompatible(ty, value)); };
            encode_timestamp(format, *value, *unit, timezone.as_deref(), ty == PgType::TimestampTz, environment)
        }
    }
}

fn date_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let days = value.date_days().ok_or_else(|| incompatible(PgType::Date, value))?;
    Ok(match format {
        Format::Binary => date_binary(days)?.to_vec(),
        Format::Text => date_text(days)?.into_bytes(),
    })
}

fn time_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let Value::Time { value, unit, .. } = value else { return Err(incompatible(PgType::Time, value)); };
    let value = nanos(*value, *unit);
    Ok(match format {
        Format::Binary => time_binary(value)?.to_vec(),
        Format::Text => time_text(value, true)?.into_bytes(),
    })
}

fn duration_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    if format == Format::Binary { return Err(unsupported(PgType::Duration, "binary writer")); }
    let Value::Duration { value, unit } = value else { return Err(incompatible(PgType::Duration, value)); };
    Ok(duration_text(nanos(*value, *unit)).into_bytes())
}

fn range_payload(value: &Value) -> Result<Vec<u8>> {
    let Value::TimestampTzRange(period) = value else { return Err(incompatible(PgType::TsTzRange, value)); };
    let mut output = Vec::with_capacity(80);
    write_range(*period, &mut output)?;
    Ok(output)
}

fn plain_payload(ty: PgType, format: Format, value: &Value) -> Result<Vec<u8>> {
    match ty {
        PgType::Bool => {
            let Value::Bool(value) = value else { return Err(incompatible(ty, value)); };
            Ok(vec![output_w29_step::boolean_byte(format == Format::Binary, *value)])
        }
        PgType::Bytes => bytes_payload(format, value),
        PgType::Uuid => uuid_payload(format, value),
        _ => text_payload(ty, value),
    }
}

fn text_payload(ty: PgType, value: &Value) -> Result<Vec<u8>> {
    match value {
        Value::Utf8(value) => Ok(value.as_bytes().to_vec()),
        Value::Keyword(value) => Ok(value.as_str().as_bytes().to_vec()),
        _ => Err(incompatible(ty, value)),
    }
}

fn bytes_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let (Value::Binary(bytes) | Value::FixedSizeBinary(bytes)) = value else { return Err(incompatible(PgType::Bytes, value)); };
    if format == Format::Binary { return Ok(bytes.clone()); }
    owned_payload(PrimitivePayload::Hex(bytes))
}

fn uuid_payload(format: Format, value: &Value) -> Result<Vec<u8>> {
    let Value::Uuid(bytes) = value else { return Err(incompatible(PgType::Uuid, value)); };
    Ok(match format {
        Format::Binary => bytes.to_vec(),
        Format::Text => uuid::Uuid::from_bytes(*bytes).to_string().into_bytes(),
    })
}

pub fn encode_timestamp(format: Format, value: i64, unit: TimeUnit, timezone: Option<&str>, zoned: bool, environment: &SessionEnvironment) -> Result<Vec<u8>> {
    let mut output = Vec::with_capacity(if format == Format::Binary { 8 } else { 64 });
    write_timestamp(format, value, unit, timezone, zoned, environment, &mut output)?;
    Ok(output)
}

fn write_timestamp(format: Format, value: i64, unit: TimeUnit, timezone: Option<&str>, zoned: bool, environment: &SessionEnvironment, output: &mut impl Write) -> Result<()> {
    if format == Format::Binary {
        let micros = nanos(value, unit).div_euclid(1000);
        let value = codec_step::arrow_micros_to_pg_timestamp(i64::try_from(micros).map_err(invalid)?)
            .ok_or_else(|| temporal_overflow("Timestamp is outside the PostgreSQL binary range"))?;
        write_bytes(output, &value.to_be_bytes())
    } else {
        let format = if environment.parameter("datestyle") == Some("iso8601") { TextDialect::Iso8601 } else { TextDialect::SpaceSeparated };
        TemporalText::timestamp(value, unit, timezone.filter(|_| zoned), format)?.write_to(output)
    }
}

/// Refuses an integer outside the width of the PostgreSQL integer type it is written as, in either format.
pub fn integer_in_range(ty: PgType, integer: i128) -> Result<()> {
    let width = match ty { PgType::Int2 => 2, PgType::Int4 => 4, _ => 8 };
    if codec_step::integer_fits_pg_width(width, integer) { return Ok(()); }
    Err(Anomaly::from_code(
        INTEGER_OUT_OF_RANGE,
        format!("{} out of range: {integer}", ty.format_name()),
    ))
}

fn integer_bytes(ty: PgType, format: Format, integer: i128) -> Result<Vec<u8>> {
    integer_payload(ty, format, integer, owned_payload)
}

fn owned_payload(payload: PrimitivePayload<'_>) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    output.try_reserve_exact(payload.byte_len()?).map_err(|_| size_error())?;
    payload.write_to(&mut output)?;
    Ok(output)
}

fn write_integer(ty: PgType, format: Format, integer: i128, output: &mut impl Write) -> Result<()> {
    integer_payload(ty, format, integer, |payload| payload.write_to(output))
}

fn integer_payload<T>(
    ty: PgType, format: Format, integer: i128, send: impl FnOnce(PrimitivePayload<'_>) -> Result<T>,
) -> Result<T> {
    integer_in_range(ty, integer)?;
    if format == Format::Text {
        return send(PrimitivePayload::Bytes(itoa::Buffer::new().format(integer as i64).as_bytes()));
    }
    match ty {
        PgType::Int2 => send(PrimitivePayload::Bytes(&(integer as i16).to_be_bytes())),
        PgType::Int4 => send(PrimitivePayload::Bytes(&(integer as i32).to_be_bytes())),
        _ => send(PrimitivePayload::Bytes(&(integer as i64).to_be_bytes())),
    }
}

fn date_binary(days: i64) -> Result<[u8; 4]> {
    let pg_days = codec_step::arrow_days_to_pg_date(days)
        .ok_or_else(|| Anomaly::from_code(DATE_OUT_OF_RANGE, "Date is outside the PostgreSQL binary date range"))?;
    Ok(pg_days.to_be_bytes())
}

fn time_binary(value: i128) -> Result<[u8; 8]> {
    Ok(i64::try_from(value / 1000).map_err(invalid)?.to_be_bytes())
}

fn write_range(period: Period, output: &mut impl Write) -> Result<()> {
    let bound = |value: i64, absent| {
        (value != absent).then(|| {
            TemporalText::timestamp(value, TimeUnit::Microsecond, Some("UTC"), TextDialect::SpaceSeparated)
        }).transpose()
    };
    let lower = bound(period.lower(), i64::MIN)?;
    let upper = bound(period.upper(), i64::MAX)?;
    write_bytes(output, b"[")?;
    if let Some(lower) = lower { lower.write_to(output)?; }
    write_bytes(output, b",")?;
    if let Some(upper) = upper { upper.write_to(output)?; }
    write_bytes(output, b")")
}

fn write_json(output: &mut impl Write, value: &impl serde::Serialize) -> Result<()> {
    serde_json::to_writer(output, value).map_err(|error| write_error(error.into()))
}

fn array_write(ty: PgType, format: Format, value: &Value) -> Result<Vec<u8>> {
    let values = match value { Value::List(_) | Value::FixedSizeList(_) => value.list_view(), _ => None }
        .ok_or_else(|| incompatible(ty, value))?;
    array_payload(ty, format, values.len(), |writer| {
        for index in 0..values.len() {
            if ty == PgType::Texts && let Some(text) = values.utf8(index) {
                writer.push(|_| Ok(ArrayElement::Text(text)))?;
            } else {
                let value = values.get(index).ok_or_else(size_error)?;
                writer.value(value.as_ref())?;
            }
        }
        Ok(())
    })
}

enum ArrayElement<'a> {
    Null,
    Integer(i128),
    Float4(f32),
    Float8(f64),
    Text(&'a str),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
impl<'a> ArrayElement<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            (value is Null || value is Undefined) <==> (out matches Ok(Self::Null)),
            out matches Ok(Self::Integer(_)) ==> (element is Int4 || element is Int8),
            out matches Ok(Self::Text(_)) ==> element is Text,
            out matches Ok(Self::Float4(_)) ==> element is Float4,
            out matches Ok(Self::Float8(_)) ==> element is Float8,
    ))]
    fn from_value(element: PgType, value: &'a Value) -> Result<Self> {
        use rtdb_storage_encoding::numeric;
        if matches!(value, Value::Null | Value::Undefined) { return Ok(Self::Null); }
        let refuse = || incompatible(element, value);
        match element {
            PgType::Int4 | PgType::Int8 => numeric::integer(value).map(Self::Integer).ok_or_else(refuse),
            PgType::Float4 => numeric::real(value).map(Self::Float4).ok_or_else(refuse),
            PgType::Float8 => numeric::number(value).map(Self::Float8).ok_or_else(refuse),
            PgType::Text => match value {
                Value::Utf8(text) => Ok(Self::Text(text)),
                Value::Keyword(keyword) => Ok(Self::Text(keyword.as_str())),
                _ => Err(refuse()),
            },
            _ => Err(refuse()),
        }
    }
}

fn array_element_type(ty: PgType) -> Result<PgType> {
    ty.descriptor().element_oid.and_then(PgType::from_oid).ok_or_else(|| unsupported(ty, "array element type"))
}

fn holds_floats(ty: PgType) -> bool { matches!(ty, PgType::Float4s | PgType::Float8s) }

fn array_payload(
    ty: PgType,
    format: Format,
    count: usize,
    visit: impl FnOnce(&mut ArrayWriter<'_, Vec<u8>>) -> Result<()>,
) -> Result<Vec<u8>> {
    let mut output = Vec::new();
    let mut scratch = String::new();
    let mut writer = ArrayWriter::begin(ty, format, count, false, &mut scratch, &mut output)?;
    visit(&mut writer)?;
    let has_nulls = writer.finish()?;
    if output_w29_step::owes_null_flag(format == Format::Binary, has_nulls) {
        let flags = output.get_mut(4..).and_then(|header| header.first_chunk_mut()).ok_or_else(size_error)?;
        *flags = 1i32.to_be_bytes();
    }
    Ok(output)
}

/// The framing of one array, independent of how its caller visits the elements.
struct ArrayWriter<'a, W> {
    element: PgType,
    frame: ArrayFrame<'a>,
    output: &'a mut W,
}

enum ArrayFrame<'a> {
    Text { index: usize, scratch: &'a mut String },
    Binary { saw_null: bool },
}

impl<'a, W: Write> ArrayWriter<'a, W> {
    fn begin(
        ty: PgType, format: Format, count: usize, has_nulls: bool, scratch: &'a mut String, output: &'a mut W,
    ) -> Result<Self> {
        let element = array_element_type(ty)?;
        let frame = match format {
            Format::Binary => {
                write_array_header(ty, element, count, has_nulls, output)?;
                ArrayFrame::Binary { saw_null: false }
            }
            Format::Text => {
                write_bytes(output, b"{")?;
                ArrayFrame::Text { index: 0, scratch }
            }
        };
        Ok(Self { element, frame, output })
    }

    fn value(&mut self, value: &Value) -> Result<()> {
        self.push(|element| ArrayElement::from_value(element, value))
    }

    fn push<'v>(&mut self, encode: impl FnOnce(PgType) -> Result<ArrayElement<'v>>) -> Result<()> {
        match &mut self.frame {
            ArrayFrame::Binary { saw_null } => {
                *saw_null |= write_binary_cell(self.element, encode(self.element)?, self.output)?;
            }
            ArrayFrame::Text { index, scratch } => {
                if output_w29_step::is_separated(false, *index) { write_bytes(self.output, b",")?; }
                write_text_cell(self.element, encode(self.element)?, scratch, self.output)?;
                *index += 1;
            }
        }
        Ok(())
    }

    fn finish(self) -> Result<bool> {
        match self.frame {
            ArrayFrame::Binary { saw_null } => Ok(saw_null),
            ArrayFrame::Text { .. } => {
                write_bytes(self.output, b"}")?;
                Ok(false)
            }
        }
    }
}

fn write_array_header(ty: PgType, element: PgType, count: usize, has_nulls: bool, output: &mut impl Write) -> Result<()> {
    let (floats, oid) = (holds_floats(ty), element.descriptor().oid);
    if output_w29_step::omits_dimension(floats, count) { return write_words(output, [0, 0, oid]); }
    let count = i32::try_from(count).map_err(invalid)?;
    write_words(output, [1, output_w29_step::null_flag(has_nulls), oid, count, 1])
}

fn write_words<const N: usize>(output: &mut impl Write, words: [i32; N]) -> Result<()> {
    write_bytes(output, words.map(i32::to_be_bytes).as_flattened())
}

fn write_array_number<const N: usize>(output: &mut impl Write, bytes: [u8; N]) -> Result<()> {
    let mut frame = [0; 12];
    let (length, value) = frame.split_at_mut(4);
    *value.first_chunk_mut::<N>().ok_or_else(size_error)? = bytes;
    length.copy_from_slice(&(N as i32).to_be_bytes());
    write_bytes(output, frame.split_at(4 + N).0)
}

/// Writes one element of a binary array and answers whether it is null.
fn write_binary_cell(element: PgType, cell: ArrayElement<'_>, output: &mut impl Write) -> Result<bool> {
    match cell {
        ArrayElement::Null => { write_null_cell(true, output)?; return Ok(true); }
        ArrayElement::Integer(value) => write_integer_cell(element, true, value, output)?,
        ArrayElement::Float4(value) => write_array_number(output, value.to_be_bytes())?,
        ArrayElement::Float8(value) => write_array_number(output, value.to_be_bytes())?,
        ArrayElement::Text(text) => {
            write_bytes(output, &i32::try_from(text.len()).map_err(invalid)?.to_be_bytes())?;
            write_bytes(output, text.as_bytes())?;
        }
    }
    Ok(false)
}

fn write_text_cell(element: PgType, cell: ArrayElement<'_>, scratch: &mut String, output: &mut impl Write) -> Result<()> {
    match cell {
        ArrayElement::Null => write_null_cell(false, output),
        ArrayElement::Integer(value) => write_integer_cell(element, false, value, output),
        ArrayElement::Float4(value) => write_float_cell(f64::from(value), Some(value), scratch, output),
        ArrayElement::Float8(value) => write_float_cell(value, None, scratch, output),
        ArrayElement::Text(text) => write_quoted_array_text(output, text),
    }
}

fn write_null_cell(binary: bool, output: &mut impl Write) -> Result<()> {
    match output_w29_step::null_cell(binary) {
        NullCell::Length => write_bytes(output, &(-1i32).to_be_bytes()),
        NullCell::Word => write_bytes(output, b"NULL"),
    }
}

fn write_integer_cell(element: PgType, binary: bool, value: i128, output: &mut impl Write) -> Result<()> {
    integer_in_range(element, value)?;
    match output_w29_step::integer_cell(binary, element == PgType::Int4) {
        IntegerCell::Four => write_array_number(output, (value as i32).to_be_bytes()),
        IntegerCell::Eight => write_array_number(output, (value as i64).to_be_bytes()),
        IntegerCell::Digits => write_bytes(output, itoa::Buffer::new().format(value as i64).as_bytes()),
    }
}

fn write_float_cell(value: f64, single: Option<f32>, scratch: &mut String, output: &mut impl Write) -> Result<()> {
    write_bytes(output, float_text(value, single, scratch))
}

fn float_text(value: f64, single: Option<f32>, scratch: &mut String) -> &[u8] {
    scratch.clear();
    rtdb_scalar::float_text::write_java_float(scratch, value, single);
    scratch.as_bytes()
}

fn write_quoted_array_text(output: &mut impl Write, text: &str) -> Result<()> {
    write_bytes(output, b"\"")?;
    let special = |byte: &u8| output_w29_step::is_escaped(*byte);
    for part in text.as_bytes().split_inclusive(special) {
        match part.split_last() {
            Some((last, plain)) if special(last) => {
                write_bytes(output, plain)?;
                write_bytes(output, &[b'\\', *last])?;
            }
            _ => write_bytes(output, part)?,
        }
    }
    write_bytes(output, b"\"")
}

fn interval_parts(value: &Value) -> Result<(i32, i32, i64)> {
    rtdb_storage_encoding::temporal_text::interval_parts(value).ok_or_else(|| incompatible(PgType::Interval, value))
}
fn decimal_text(value: &rtdb_storage_encoding::decimal_text::DecimalValue) -> String { rtdb_storage_encoding::decimal_text::decimal_text(value) }
fn unsupported(ty: PgType, operation: &str) -> Anomaly { Anomaly::from_code(UNSUPPORTED_VALUE_OPERATION, format!("{} has no {operation}", ty.descriptor().name)) }
fn incompatible(ty: PgType, value: &Value) -> Anomaly { Anomaly::from_code(INCOMPATIBLE_VALUE, format!("Cannot serialize {:?} as {}", value.logical_type(), ty.descriptor().name)) }

fn json(value: &Value, ld: bool, output: &mut String, depth: usize) -> Result<()> {
    let below = output_w29_step::member_depth(depth).ok_or_else(size_error)?;
    match value {
        Value::Struct(fields) => json_fields(fields.iter(), ld, output, below),
        Value::Map { entries, .. } => json_entries(entries, ld, output, below),
        Value::List(_) | Value::FixedSizeList(_) => json_elements(value, ld, output, below),
        Value::Set(_) => json_set(value, ld, output, below),
        value => json_scalar(value, ld, output),
    }
}
fn json_fields<'a>(fields: impl Iterator<Item = (&'a String, &'a Value)>, ld: bool, output: &mut String, depth: usize) -> Result<()> {
    output.push('{');
    for (index, (key, value)) in fields.filter(|(_, value)| !is_absent(value)).enumerate() { json_separator(index, output); json_member(key, value, ld, output, depth)?; }
    output.push('}');
    Ok(())
}
fn json_entries(entries: &[(Value, Value)], ld: bool, output: &mut String, depth: usize) -> Result<()> {
    output.push('{');
    for (index, (key, value)) in entries.iter().enumerate() { json_separator(index, output); json_member(&display_key(key)?, value, ld, output, depth)?; }
    output.push('}');
    Ok(())
}
fn json_set(value: &Value, ld: bool, output: &mut String, depth: usize) -> Result<()> {
    if !ld { return json_elements(value, ld, output, depth); }
    output.push_str("{\"@type\":\"xt:set\",\"@value\":");
    json_elements(value, ld, output, depth)?;
    output.push('}');
    Ok(())
}
fn json_separator(index: usize, output: &mut String) { if output_w29_step::is_separated(false, index) { output.push(','); } }
fn json_member(key: &str, value: &Value, ld: bool, output: &mut String, depth: usize) -> Result<()> { json_string(key, output)?; output.push(':'); json(value, ld, output, depth) }
fn json_elements(value: &Value, ld: bool, output: &mut String, depth: usize) -> Result<()> {
    let values = value.list_view().ok_or_else(|| incompatible(PgType::Json, value))?;
    output.push('[');
    for (index, value) in values.iter().enumerate() { json_separator(index, output); json(value.as_ref(), ld, output, depth)?; }
    output.push(']');
    Ok(())
}
fn json_scalar(value: &Value, ld: bool, output: &mut String) -> Result<()> {
    match value {
        Value::Null | Value::Undefined => output.push_str("null"),
        Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
        Value::F32(value) => json_float(f64::from(*value), Some(*value), output)?,
        Value::F64(value) => json_float(*value, None, output)?,
        Value::Decimal(value) => json_tagged("xt:decimal", &decimal_text(value), ld, output)?,
        Value::Utf8(value) => json_string(value, output)?,
        value => match rtdb_storage_encoding::numeric::integer(value) {
            Some(integer) => {
                use std::fmt::Write as _;
                write!(output, "{integer}").map_err(invalid)?;
            }
            None => json_text(value, ld, output)?,
        },
    }
    Ok(())
}
fn json_float(value: f64, single: Option<f32>, output: &mut String) -> Result<()> {
    if !value.is_finite() { return Err(invalid("JSON cannot encode a non-finite number")); }
    rtdb_scalar::float_text::write_java_float(output, value, single);
    Ok(())
}
/// A number that JSON-LD names by its type, and that plain JSON writes without quotes.
fn json_tagged(tag: &str, text: &str, ld: bool, output: &mut String) -> Result<()> { if ld { tagged_json(tag, text, output) } else { output.push_str(text); Ok(()) } }
/// A scalar that JSON has no form for. Plain JSON leaves the zone name out of a zoned timestamp.
fn json_text(value: &Value, ld: bool, output: &mut String) -> Result<()> {
    let (tag, text) = scalar_text(value)?;
    if ld { return tagged_json(tag, &text, output); }
    let zoned = matches!(value, Value::Timestamp { timezone: Some(_), .. });
    json_string(text.split_once('[').filter(|_| zoned).map_or(text.as_str(), |(instant, _)| instant), output)
}
fn json_string(value: &str, output: &mut String) -> Result<()> { output.push_str(&serde_json::to_string(value).map_err(invalid)?); Ok(()) }
fn tagged_json(tag: &str, text: &str, output: &mut String) -> Result<()> { output.push_str("{\"@type\":"); json_string(tag, output)?; output.push_str(",\"@value\":"); json_string(text, output)?; output.push('}'); Ok(()) }
fn scalar_text(value: &Value) -> Result<(&'static str, String)> {
    Ok(match value {
        Value::Keyword(value) => ("xt:keyword", value.as_str().into()), Value::Uuid(value) => ("xt:uuid", uuid::Uuid::from_bytes(*value).to_string()),
        Value::DateDay(days) => ("xt:date", date_text(i64::from(*days))?), Value::DateMilli(value) => ("xt:date", date_text(value.div_euclid(rtdb_storage_encoding::calendar::MILLIS_PER_DAY))?),
        Value::Time { value, unit, .. } => ("xt:time", time_text(nanos(*value, *unit), false)?),
        Value::Timestamp { value, unit, timezone, .. } => (timestamp_tag(timezone.is_some()), timestamp_text(*value, *unit, timezone.as_deref(), TextDialect::Iso8601)?),
        Value::Duration { value, unit } => ("xt:duration", duration_text(nanos(*value, *unit))),
        value @ (Value::IntervalYearMonth(_) | Value::IntervalDayTime { .. } | Value::IntervalMonthDayMicro { .. } | Value::IntervalMonthDayNano { .. }) => { let (months, days, nanos) = interval_parts(value)?; ("xt:interval", interval_text(months, days, nanos)) },
        _ => return Err(Anomaly::from_code(JSON_ENCODE, "Value has no pinned JSON representation")),
    })
}
fn timestamp_tag(zoned: bool) -> &'static str { if zoned { "xt:timestamptz" } else { "xt:timestamp" } }
fn display_key(value: &Value) -> Result<String> { match value { Value::Utf8(value) => Ok(value.clone()), Value::Keyword(value) => Ok(value.as_str().into()), Value::Null => Ok("null".into()), Value::Bool(value) => Ok(value.to_string()), value => rtdb_storage_encoding::numeric::integer(value).map(|value| value.to_string()).map(Ok).unwrap_or_else(|| scalar_text(value).map(|(_, text)| text)) } }

fn is_absent(value: &Value) -> bool { matches!(value, Value::Null | Value::Undefined) }

fn time_text(value: i128, force_seconds: bool) -> Result<String> {
    rtdb_storage_encoding::temporal_text::time_text(value, force_seconds)
}

fn timestamp_text(value: i64, unit: TimeUnit, timezone: Option<&str>, dialect: TextDialect) -> Result<String> {
    rtdb_storage_encoding::temporal_text::timestamp_with_dialect(value, unit, timezone, dialect)
}

/// An anomaly's plain JSON projection, whatever the JSON fallback format: an error carries no JSON-LD tags.
pub fn encode_error(error: &Anomaly, format: PgType) -> Result<Vec<u8>> {
    if format == PgType::Transit {
        return Err(unsupported(format, "error writer"));
    }
    let mut output = Vec::new();
    write_json(&mut output, &rtdb_storage_encoding::diagnostics::JsonAnomaly::from(error))?;
    Ok(output)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_arrays_offer_a_whole_header_and_a_whole_fixed_element_per_write() {
        #[derive(Default)]
        struct Writes(Vec<Vec<u8>>);
        impl Write for Writes {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.push(bytes.to_vec());
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }

        let mut scratch = String::new();
        let mut writes = Writes::default();
        let mut writer = ArrayWriter::begin(PgType::Int4s, Format::Binary, 2, true, &mut scratch, &mut writes).unwrap();
        writer.value(&Value::I32(-4)).unwrap();
        writer.value(&Value::Null).unwrap();
        assert!(writer.finish().unwrap());
        let mut writer = ArrayWriter::begin(PgType::Float8s, Format::Binary, 1, false, &mut scratch, &mut writes).unwrap();
        writer.value(&Value::F64(-0.0)).unwrap();
        assert!(!writer.finish().unwrap());
        let writer = ArrayWriter::begin(PgType::Float4s, Format::Binary, 0, false, &mut scratch, &mut writes).unwrap();
        assert!(!writer.finish().unwrap());
        let words = |words: &[i32]| words.iter().flat_map(|word| word.to_be_bytes()).collect::<Vec<_>>();
        assert_eq!(writes.0, vec![
            words(&[1, 1, 23, 2, 1]), words(&[4, -4]), words(&[-1]),
            words(&[1, 0, 701, 1, 1]), words(&[8, i32::MIN, 0]), words(&[0, 0, 700]),
        ]);
    }

    #[test]
    fn retained_arrays_borrow_text_and_use_scalar_numeric_conversions() {
        let env = SessionEnvironment::default();
        let text = Value::Utf8("quoted\"\\é".into());
        let keyword = Value::Keyword(rtdb_storage_encoding::id::Keyword::from_name("topic/name"));
        for value in [&text, &keyword] {
            let original = match value {
                Value::Utf8(text) => text.as_str(),
                Value::Keyword(keyword) => keyword.as_str(),
                _ => unreachable!(),
            };
            let ArrayElement::Text(borrowed) = ArrayElement::from_value(PgType::Text, value).unwrap() else { panic!() };
            assert!(std::ptr::eq(borrowed, original));
        }
        let texts = Value::list(vec![text, keyword, Value::Null]);
        assert_eq!(
            encode_value(PgType::Texts, Format::Text, &texts, &env).unwrap().as_slice(),
            r#"{"quoted\"\\é","topic/name",NULL}"#.as_bytes(),
        );
        for (ty, value) in [
            (PgType::Int4s, Value::I64(i64::from(i32::MAX) + 1)),
            (PgType::Int8s, Value::U64(u64::MAX)),
            (PgType::Int8s, Value::I16(-7)),
            (PgType::Float4s, Value::I64((1 << 54) + (1 << 30) + 1)),
            (PgType::Float8s, Value::F32(-0.0)),
            (PgType::Texts, Value::I32(7)),
        ] {
            let element = array_element_type(ty).unwrap();
            let scalar = encode_value(element, Format::Binary, &value, &env);
            let array = encode_value(ty, Format::Binary, &Value::list(vec![value]), &env);
            match scalar {
                Ok(bytes) => {
                    let encoded = array.unwrap();
                    assert_eq!(&encoded[20..24], &(bytes.len() as i32).to_be_bytes());
                    assert_eq!(&encoded[24..], bytes.as_slice());
                }
                Err(error) => assert_eq!(array.unwrap_err(), error),
            }
        }
    }

    #[test]
    fn a_failed_separator_stops_before_reading_the_next_array_element() {
        let mut bytes = [0; 2];
        let mut out = bytes.as_mut_slice();
        let mut scratch = String::new();
        let mut writer = ArrayWriter::begin(PgType::Int4s, Format::Text, 2, false, &mut scratch, &mut out).unwrap();
        writer.push(|_| Ok(ArrayElement::Integer(1))).unwrap();
        let mut visited = false;
        let result = writer.push(|_| {
            visited = true;
            Ok(ArrayElement::Null)
        });
        assert!(result.is_err());
        assert!(!visited);
        assert_eq!(&bytes, b"{1");
    }
}
