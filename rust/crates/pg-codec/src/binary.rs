#[path = "binary_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binary_step;

use std::{io::Write, sync::Arc};

use arrow_array::{ArrayRef, Int32Array, Int64Array, NullArray, builder::StringBuilder};
use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};
use rtdb_value::{byte_reader::{Misread, Reader}, error::{Anomaly, Result}, logical::TimeUnit, value::Value};
use crate::PgType;
use crate::codec_step::{self, BinaryArrayShape};
use crate::errors::{
    UNSUPPORTED_BINARY_TYPE, UNSUPPORTED_JSONB_VERSION, invalid, numeric_overflow, size_error,
    temporal_overflow,
};
use crate::numeric::Numeric;
use crate::output::write_bytes;
use binary_step::{self as step, Leading, Rescale};

pub(crate) fn read(ty: PgType, bytes: &[u8]) -> Result<Value> {
    match ty {
        PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword => Ok(Value::Utf8(utf8(bytes)?.to_owned())),
        PgType::Bytes => Ok(Value::Binary(bytes.to_vec())),
        PgType::Numeric => read_numeric(bytes)?.into_value(),
        PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Float4 | PgType::Float8 | PgType::Bool | PgType::Uuid => read_fixed(bytes, |input| read_scalar(ty, input)),
        PgType::Timestamp | PgType::TimestampTz | PgType::Date | PgType::Time | PgType::Interval => read_fixed(bytes, |input| read_temporal(ty, input)),
        PgType::Float4s | PgType::Float8s | PgType::Int4s | PgType::Int8s | PgType::Texts => read_list(ty, bytes),
        PgType::Jsonb | PgType::Json | PgType::JsonLd | PgType::TsTzRange => read_document(ty, bytes),
        PgType::Transit | PgType::Duration | PgType::Oid | PgType::RegClass | PgType::RegProc => Err(no_reader()),
    }
}

fn no_reader() -> Anomaly { Anomaly::from_code(UNSUPPORTED_BINARY_TYPE, "This PostgreSQL type has no binary reader") }

fn utf8(bytes: &[u8]) -> Result<&str> { std::str::from_utf8(bytes).map_err(invalid) }

fn read_scalar(ty: PgType, input: &mut Input<'_>) -> Result<Value> {
    Ok(match ty {
        PgType::Int2 => Value::I16(input.i16()?),
        PgType::Int4 => Value::I32(input.i32()?),
        PgType::Int8 => Value::I64(input.i64()?),
        PgType::Float4 => Value::F32(f32::from_bits(input.i32()? as u32)),
        PgType::Float8 => Value::F64(f64::from_bits(input.i64()? as u64)),
        PgType::Bool => Value::Bool(boolean(input)?),
        PgType::Uuid => Value::Uuid(input.uuid()?),
        _ => return Err(no_reader()),
    })
}

fn read_temporal(ty: PgType, input: &mut Input<'_>) -> Result<Value> {
    match ty {
        PgType::Timestamp => Value::timestamp(input.timestamp_micros()?, TimeUnit::Microsecond, None),
        PgType::TimestampTz => Value::timestamp(input.timestamp_micros()?, TimeUnit::Microsecond, Some("Z".into())),
        PgType::Date => Ok(Value::DateDay(input.date_days()?)),
        PgType::Time => Ok(Value::Time { value: input.time_nanos()?, unit: TimeUnit::Nanosecond, bit_width: 64 }),
        PgType::Interval => input.interval_parts().map(interval_value),
        _ => Err(no_reader()),
    }
}

fn interval_value((months, days, nanoseconds): (i32, i32, i64)) -> Value {
    if step::has_months_alone(days, nanoseconds) { Value::IntervalYearMonth(months) } else { Value::IntervalMonthDayMicro { months, days, nanoseconds } }
}

fn read_list(ty: PgType, bytes: &[u8]) -> Result<Value> {
    match ty {
        PgType::Float4s | PgType::Float8s => crate::float_array::read_value(ty, crate::Format::Binary, bytes),
        _ => read_fixed(bytes, |input| array_read(ty, input)),
    }
}

fn read_document(ty: PgType, bytes: &[u8]) -> Result<Value> {
    if ty != PgType::Jsonb { return crate::text::read_text(ty.descriptor().oid as u32, utf8(bytes)?); }
    let mut input = Input(Reader::new(bytes));
    if input.byte()? != 1 { return Err(Anomaly::from_code(UNSUPPORTED_JSONB_VERSION, "Unsupported binary jsonb version")); }
    crate::text::read_text(114, utf8(input.0.left())?)
}

fn boolean(input: &mut Input<'_>) -> Result<bool> {
    codec_step::binary_bool_decode(input.byte()?).ok_or_else(|| invalid("Invalid binary boolean value"))
}

fn array_read(ty: PgType, input: &mut Input<'_>) -> Result<Value> {
    let Some((count, element)) = array_header(ty, input)? else { return Ok(Value::list(Vec::new())); };
    let mut values = Vec::with_capacity(count);
    for _ in 0..count {
        let value = if ty == PgType::Texts {
            array_text_element(input)?.map_or(Value::Null, |text| Value::Utf8(text.to_owned()))
        } else {
            read(element, array_element(input)?)?
        };
        values.push(match (ty, value) { (PgType::Int4s, Value::I64(value)) => Value::I32(value as i32), (PgType::Int8s, Value::I32(value)) => Value::I64(i64::from(value)), (_, value) => value });
    }
    Ok(Value::list(values))
}

pub(crate) fn read_array_argument(ty: PgType, bytes: &[u8]) -> Result<ArrayRef> {
    let mut input = Input(Reader::new(bytes));
    let child = match array_header(ty, &mut input)? {
        None => Arc::new(NullArray::new(0)),
        Some((count, element)) => read_array_children(ty, count, element, &mut input)?,
    };
    input.end()?;
    crate::array_argument(child)
}

fn read_array_children(ty: PgType, count: usize, element: PgType, input: &mut Input<'_>) -> Result<ArrayRef> {
    match ty {
        PgType::Int4s => {
            let mut values = Vec::with_capacity(count);
            for _ in 0..count { values.push(array_integer(element, array_element(input)?)? as i32); }
            Ok(Arc::new(Int32Array::from(values)))
        }
        PgType::Int8s => {
            let mut values = Vec::with_capacity(count);
            for _ in 0..count { values.push(array_integer(element, array_element(input)?)?); }
            Ok(Arc::new(Int64Array::from(values)))
        }
        PgType::Texts => {
            let mut builder = StringBuilder::with_capacity(count, 0);
            for _ in 0..count { builder.append_option(array_text_element(input)?); }
            Ok(Arc::new(builder.finish()))
        }
        _ => Err(invalid("Unsupported binary array type")),
    }
}

fn array_integer(ty: PgType, bytes: &[u8]) -> Result<i64> {
    match ty {
        PgType::Int4 => Ok(i64::from(i32::from_be_bytes(crate::fixed_binary(bytes)?))),
        PgType::Int8 => Ok(i64::from_be_bytes(crate::fixed_binary(bytes)?)),
        _ => Err(invalid("Unsupported binary array element type")),
    }
}

fn array_header(ty: PgType, input: &mut Input<'_>) -> Result<Option<(usize, PgType)>> {
    let dimensions = input.i32()?;
    let flags = input.i32()?;
    let oid = input.i32()?;
    let nullable = ty == PgType::Texts;
    match codec_step::binary_array_header_valid(dimensions, flags, nullable) {
        BinaryArrayShape::Empty => return Ok(None),
        BinaryArrayShape::OneDim => {}
        BinaryArrayShape::Invalid => {
            return Err(invalid(if nullable { "Binary text array requires one dimension and flags 0 or 1" }
                else { "Binary array requires one dimension and non-null elements" }));
        }
    }
    let count = usize::try_from(input.i32()?).map_err(invalid)?;
    let _lower = input.i32()?;
    if !codec_step::binary_array_count_fits(count, input.0.left().len()) { return Err(invalid("Binary array count exceeds remaining bytes")); }
    let element = match (ty, oid) { (PgType::Texts, 25) => PgType::Text, (PgType::Int4s | PgType::Int8s, 23) => PgType::Int4, (PgType::Int4s | PgType::Int8s, 20) => PgType::Int8, _ => return Err(invalid("Unsupported binary array element OID")) };
    Ok(Some((count, element)))
}

fn array_element<'a>(input: &mut Input<'a>) -> Result<&'a [u8]> {
    nullable_array_element(input)?.ok_or_else(|| invalid("Binary array reader does not support null elements"))
}

fn array_text_element<'a>(input: &mut Input<'a>) -> Result<Option<&'a str>> {
    nullable_array_element(input)?.map(|bytes| std::str::from_utf8(bytes).map_err(invalid)).transpose()
}

fn nullable_array_element<'a>(input: &mut Input<'a>) -> Result<Option<&'a [u8]>> {
    let length = input.i32()?;
    if length == -1 { return Ok(None); }
    let length = usize::try_from(length).map_err(|_| invalid("Invalid binary array element length"))?;
    input.take(length).map(Some)
}

pub(crate) fn read_numeric(bytes: &[u8]) -> Result<Numeric> { numeric_read(&mut Input(Reader::new(bytes))) }

fn numeric_read(input: &mut Input<'_>) -> Result<Numeric> {
    let count = input.i16()?;
    if count == 0 { return Numeric::new(BigInt::zero(), 0); }
    let weight = input.i16()?;
    let sign = input.i16()?;
    let scale = input.i16()?;
    if step::digits_truncated(count, input.0.left().len()) { return Err(invalid("Truncated PostgreSQL numeric digits")); }
    let coefficient = rescaled(numeric_digits(count, input)?, step::exponent(count, weight, scale))?;
    Numeric::new(if sign == 0 { coefficient } else { -coefficient }, i32::from(scale))
}

fn numeric_digits(count: i16, input: &mut Input<'_>) -> Result<BigInt> {
    let mut coefficient = BigInt::zero();
    for _ in 0..count { coefficient = coefficient * 10000 + input.i16()?; }
    Ok(coefficient)
}

fn rescaled(coefficient: BigInt, exponent: i32) -> Result<BigInt> {
    if coefficient.is_zero() { return Ok(coefficient); }
    let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
    match step::rescale(exponent, digits) {
        Rescale::Raise(places) => Ok(coefficient * BigInt::from(10).pow(places)),
        Rescale::Overflow => Err(invalid("Decimal exceeds the pinned value writer precision")),
        Rescale::Vanish => Ok(BigInt::zero()),
        Rescale::Lower(places) => Ok(coefficient / BigInt::from(10).pow(places)),
    }
}

pub(crate) fn numeric_allocation_bound(unscaled: &[u8], scale: i32) -> Result<usize> {
    if scale == i32::MIN { return Err(invalid("PostgreSQL numeric scale magnitude exceeds signed integer range")); }
    let has_nonzero = unscaled.iter().any(|byte| *byte != 0);
    codec_step::numeric_binary_alloc_bound(unscaled.len(), scale, has_nonzero).ok_or_else(size_error)
}

pub(crate) fn numeric_write(unscaled: &[u8], scale: i32) -> Result<Vec<u8>> {
    let numeric = NumericPayload::new(unscaled, scale)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(numeric.len).map_err(invalid)?;
    numeric.write_to(&mut bytes)?;
    Ok(bytes)
}

pub(crate) fn write_numeric(unscaled: &[u8], scale: i32, output: &mut impl Write) -> Result<()> {
    NumericPayload::new(unscaled, scale)?.write_to(output)
}

/// The base-10000 digits of a coefficient, the lowest first.
fn digit_groups(mut coefficient: BigInt, scale: i32) -> Result<Vec<u16>> {
    let mut digits = Vec::new();
    match step::leading(scale) {
        Leading::Split { low, lift } => {
            let factor = BigInt::from(10).pow(low);
            digits.push(digit_group((&coefficient % &factor) * BigInt::from(10).pow(lift))?);
            coefficient /= factor;
        }
        Leading::Raise(places) => coefficient *= BigInt::from(10).pow(places),
        Leading::Whole => {}
    }
    while !coefficient.is_zero() {
        digits.push(digit_group(&coefficient % 10000u32)?);
        coefficient /= 10000u32;
    }
    Ok(digits)
}

fn digit_group(group: BigInt) -> Result<u16> { group.to_u16().ok_or_else(|| invalid("Numeric digit overflow")) }

struct NumericPayload {
    header: [i16; 4],
    digits: Vec<u16>,
    zero_groups: usize,
    len: usize,
}

impl NumericPayload {
    fn new(unscaled: &[u8], scale: i32) -> Result<Self> {
        numeric_allocation_bound(unscaled, scale)?;
        let signed = BigInt::from_signed_bytes_be(unscaled);
        let sign = step::sign_word(signed.is_positive());
        let fraction_groups = step::fraction_groups(scale)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric scale overflow"))?;
        let zero_groups = step::zero_groups(scale, signed.is_zero());
        let digits = digit_groups(signed.abs(), scale)?;
        let (groups, len) = step::payload_size(digits.len(), zero_groups).ok_or_else(size_error)?;
        let count = step::count_word(groups)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric digit count exceeds i16"))?;
        let dscale = step::scale_word(scale)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric scale exceeds i16"))?;
        let weight = step::weight_word(count, fraction_groups)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric weight exceeds i16"))?;
        Ok(Self { header: [count, weight, sign, dscale], digits, zero_groups, len })
    }

    fn write_to(&self, output: &mut impl Write) -> Result<()> {
        let mut header = [0; 8];
        for (word, bytes) in self.header.into_iter().zip(header.chunks_exact_mut(2)) {
            bytes.copy_from_slice(&word.to_be_bytes());
        }
        write_bytes(output, &header)?;
        for digit in self.digits.iter().rev() {
            write_bytes(output, &digit.to_be_bytes())?;
        }
        const ZERO_BYTES: [u8; 2048] = [0; 2048];
        let mut remaining = self.zero_groups * 2;
        while remaining != 0 {
            let chunk = step::zero_chunk(remaining, ZERO_BYTES.len());
            write_bytes(output, ZERO_BYTES.split_at(chunk).0)?;
            remaining -= chunk;
        }
        Ok(())
    }
}

pub(super) fn read_fixed<'a, T>(bytes: &'a [u8], read: impl FnOnce(&mut Input<'a>) -> Result<T>) -> Result<T> {
    let mut input = Input(Reader::new(bytes));
    let value = read(&mut input)?;
    input.end()?;
    Ok(value)
}

fn misread(why: Misread) -> Anomaly {
    invalid(match why {
        Misread::Truncated | Misread::Limit => "Truncated PostgreSQL binary value",
        Misread::Trailing => "Trailing bytes in PostgreSQL binary value",
    })
}

/// The values of PostgreSQL's binary format, read one after another.
pub(super) struct Input<'a>(Reader<'a>);
impl<'a> Input<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8]> { self.0.take(length).map_err(misread) }
    fn byte(&mut self) -> Result<u8> { self.0.u8().map_err(misread) }
    fn i16(&mut self) -> Result<i16> { self.0.u16_be().map(|bits| bits as i16).map_err(misread) }
    fn i32(&mut self) -> Result<i32> { self.0.u32_be().map(|bits| bits as i32).map_err(misread) }
    fn i64(&mut self) -> Result<i64> { self.0.u64_be().map(|bits| bits as i64).map_err(misread) }
    fn end(&self) -> Result<()> { self.0.finish().map_err(misread) }

    pub(super) fn timestamp_micros(&mut self) -> Result<i64> {
        codec_step::pg_timestamp_to_arrow_micros(self.i64()?)
            .ok_or_else(|| temporal_overflow("Timestamp exceeds Arrow microsecond range"))
    }

    pub(super) fn date_days(&mut self) -> Result<i32> {
        codec_step::pg_date_to_arrow_days(self.i32()?)
            .ok_or_else(|| invalid("Date exceeds Arrow Date32 range"))
    }

    pub(super) fn time_nanos(&mut self) -> Result<i64> {
        codec_step::pg_time_micros_to_nanos(self.i64()?)
            .ok_or_else(|| invalid("Time is outside a day"))
    }

    pub(super) fn interval_parts(&mut self) -> Result<(i32, i32, i64)> {
        let nanoseconds = codec_step::pg_interval_micros_to_nanos(self.i64()?)
            .ok_or_else(|| invalid("Interval overflow"))?;
        let days = self.i32()?;
        let months = self.i32()?;
        Ok((months, days, nanoseconds))
    }

    pub(super) fn uuid(&mut self) -> Result<[u8; 16]> {
        self.0.array().map_err(misread)
    }
}
