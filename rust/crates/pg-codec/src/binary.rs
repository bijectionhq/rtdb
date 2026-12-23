use std::{io::Write, sync::Arc};

use arrow_array::{ArrayRef, Int32Array, Int64Array, NullArray, builder::StringBuilder};
use num_bigint::BigInt;
use num_traits::{Signed, ToPrimitive, Zero};
use rtdb_value::{error::{Anomaly, Result}, logical::TimeUnit, value::Value};
use crate::PgType;
use crate::errors::{
    UNSUPPORTED_BINARY_TYPE, UNSUPPORTED_JSONB_VERSION, invalid, numeric_overflow, size_error,
    temporal_overflow,
};
use crate::numeric::Numeric;
use crate::output::write_bytes;


pub(crate) const PG_EPOCH_MICROS: i64 = 946_684_800_000_000;
pub(crate) const PG_EPOCH_DAYS: i32 = 10_957;

pub(crate) fn read(ty: PgType, bytes: &[u8]) -> Result<Value> {
    let mut input = Input(bytes);
    let value = match ty {
        PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword => Value::Utf8(std::str::from_utf8(bytes).map_err(invalid)?.to_owned()),
        PgType::Int2 => Value::I16(input.i16()?), PgType::Int4 => Value::I32(input.i32()?), PgType::Int8 => Value::I64(input.i64()?),
        PgType::Float4 => Value::F32(f32::from_bits(input.i32()? as u32)), PgType::Float8 => Value::F64(f64::from_bits(input.i64()? as u64)),
        PgType::Bool => Value::Bool(boolean(&mut input)?),
        PgType::Numeric => numeric_read(&mut input)?.into_value()?,
        PgType::Timestamp | PgType::TimestampTz => Value::Timestamp {
            value: input.timestamp_micros()?,
            unit: TimeUnit::Microsecond,
            timezone: (ty == PgType::TimestampTz).then(|| "Z".into()),
        },
        PgType::Date => Value::DateDay(input.date_days()?),
        PgType::Time => Value::Time { value: input.time_nanos()?, unit: TimeUnit::Nanosecond, bit_width: 64 },
        PgType::Interval => { let (months, days, nanoseconds) = input.interval_parts()?; if nanoseconds == 0 && days == 0 { Value::IntervalYearMonth(months) } else { Value::IntervalMonthDayMicro { months, days, nanoseconds } } },
        PgType::Bytes => Value::Binary(bytes.to_vec()),
        PgType::Uuid => Value::Uuid(input.uuid()?),
        PgType::Float4s | PgType::Float8s => return crate::float_array::read_value(ty, crate::Format::Binary, bytes),
        PgType::Int4s | PgType::Int8s | PgType::Texts => array_read(ty, &mut input)?,
        PgType::Jsonb => { if input.byte()? != 1 { return Err(Anomaly::from_code(UNSUPPORTED_JSONB_VERSION, "Unsupported binary jsonb version")); } return crate::text::read_text(114, std::str::from_utf8(input.0).map_err(invalid)?); },
        PgType::Json | PgType::JsonLd | PgType::TsTzRange => return crate::text::read_text(ty.descriptor().oid as u32, std::str::from_utf8(bytes).map_err(invalid)?),
        PgType::Transit | PgType::Duration | PgType::Oid | PgType::RegClass | PgType::RegProc => return Err(Anomaly::from_code(UNSUPPORTED_BINARY_TYPE, "This PostgreSQL type has no binary reader")),
    };
    if !matches!(ty, PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword | PgType::Bytes | PgType::Numeric) { input.end()?; }
    Ok(value)
}

fn boolean(input: &mut Input<'_>) -> Result<bool> {
    match input.byte()? {
        0 => Ok(false),
        1 => Ok(true),
        _ => Err(invalid("Invalid binary boolean value")),
    }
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
    let mut input = Input(bytes);
    let child: ArrayRef = match array_header(ty, &mut input)? {
        None => Arc::new(NullArray::new(0)),
        Some((count, element)) => match ty {
            PgType::Int4s => {
                let mut values = Vec::with_capacity(count);
                for _ in 0..count { values.push(array_integer(element, array_element(&mut input)?)? as i32); }
                Arc::new(Int32Array::from(values))
            }
            PgType::Int8s => {
                let mut values = Vec::with_capacity(count);
                for _ in 0..count { values.push(array_integer(element, array_element(&mut input)?)?); }
                Arc::new(Int64Array::from(values))
            }
            PgType::Texts => {
                let mut builder = StringBuilder::with_capacity(count, 0);
                for _ in 0..count {
                    builder.append_option(array_text_element(&mut input)?);
                }
                Arc::new(builder.finish())
            }
            _ => return Err(invalid("Unsupported binary array type")),
        },
    };
    if !input.0.is_empty() { return Err(invalid("Trailing bytes in PostgreSQL binary value")); }
    crate::array_argument(child)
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
    if dimensions == 0 { return Ok(None); }
    let nullable = ty == PgType::Texts;
    if dimensions != 1 || (flags != 0 && !(nullable && flags == 1)) {
        return Err(invalid(if nullable { "Binary text array requires one dimension and flags 0 or 1" }
            else { "Binary array requires one dimension and non-null elements" }));
    }
    let count = usize::try_from(input.i32()?).map_err(invalid)?;
    let _lower = input.i32()?;
    if count > input.0.len() / 4 { return Err(invalid("Binary array count exceeds remaining bytes")); }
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

pub(crate) fn read_numeric(bytes: &[u8]) -> Result<Numeric> { numeric_read(&mut Input(bytes)) }

fn numeric_read(input: &mut Input<'_>) -> Result<Numeric> {
    let count = i32::from(input.i16()?);
    if count == 0 { return Numeric::new(BigInt::zero(), 0); }
    let weight = i32::from(input.i16()?);
    let sign = input.i16()?;
    let scale = i32::from(input.i16()?);
    if count > 0 && count as usize > input.0.len() / 2 { return Err(invalid("Truncated PostgreSQL numeric digits")); }
    let mut coefficient = BigInt::zero();
    for _ in 0..count { coefficient = coefficient * 10000 + input.i16()?; }
    let exponent = (weight - count + 1) * 4 + scale;
    if !coefficient.is_zero() {
        let digits = coefficient.to_str_radix(10).trim_start_matches('-').len();
        if exponent >= 0 {
            if digits + exponent as usize > 64 { return Err(invalid("Decimal exceeds the pinned value writer precision")); }
            coefficient *= BigInt::from(10).pow(exponent as u32);
        } else if exponent.unsigned_abs() as usize >= digits {
            coefficient = BigInt::zero();
        } else {
            coefficient /= BigInt::from(10).pow(exponent.unsigned_abs());
        }
    }
    if sign != 0 { coefficient = -coefficient; }
    Numeric::new(coefficient, scale)
}

pub(crate) fn numeric_allocation_bound(unscaled: &[u8], scale: i32) -> Result<usize> {
    if scale == i32::MIN { return Err(invalid("PostgreSQL numeric scale magnitude exceeds signed integer range")); }
    let zero_groups = if scale < 0 && unscaled.iter().any(|byte| *byte != 0) { scale.unsigned_abs() as usize / 4 } else { 0 };
    zero_groups.checked_add(unscaled.len()).and_then(|groups| groups.checked_mul(2)).and_then(|bytes| bytes.checked_add(8)).ok_or_else(size_error)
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
        let sign = if signed <= BigInt::zero() { 0x4000 } else { 0 };
        let mut coefficient = signed.abs();
        let fraction_groups = if scale > 0 {
            scale
                .checked_add(3)
                .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric scale overflow"))?
                / 4
        } else {
            0
        };
        let zero_groups = if scale < 0 && !coefficient.is_zero() { scale.unsigned_abs() as usize / 4 } else { 0 };
        let mut digits = Vec::<u16>::new();
        let digit_overflow = || invalid("Numeric digit overflow");
        if scale > 0 && scale % 4 != 0 {
            let factor = BigInt::from(10).pow((scale % 4) as u32);
            let digit = (&coefficient % &factor) * BigInt::from(10).pow((4 - scale % 4) as u32);
            digits.push(digit.to_u16().ok_or_else(digit_overflow)?);
            coefficient /= factor;
        } else if scale < 0 {
            coefficient *= BigInt::from(10).pow(scale.unsigned_abs() % 4);
        }
        while !coefficient.is_zero() {
            digits.push((&coefficient % 10000u32).to_u16().ok_or_else(digit_overflow)?);
            coefficient /= 10000u32;
        }
        let count = digits.len().checked_add(zero_groups).ok_or_else(size_error)?;
        let len = count.checked_mul(2).and_then(|bytes| bytes.checked_add(8)).ok_or_else(size_error)?;
        let ndigits = i16::try_from(count)
            .map_err(|_| numeric_overflow("PostgreSQL binary numeric digit count exceeds i16"))?;
        let dscale = i16::try_from(scale.max(0))
            .map_err(|_| numeric_overflow("PostgreSQL binary numeric scale exceeds i16"))?;
        let weight = i32::from(ndigits)
            .checked_sub(fraction_groups)
            .and_then(|w| w.checked_sub(1))
            .and_then(|w| i16::try_from(w).ok())
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric weight exceeds i16"))?;
        let header = [ndigits, weight, sign, dscale];
        Ok(Self { header, digits, zero_groups, len })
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
            let chunk = remaining.min(ZERO_BYTES.len());
            write_bytes(output, ZERO_BYTES.split_at(chunk).0)?;
            remaining -= chunk;
        }
        Ok(())
    }
}

pub(super) fn read_fixed<'a, T>(bytes: &'a [u8], read: impl FnOnce(&mut Input<'a>) -> Result<T>) -> Result<T> {
    let mut input = Input(bytes);
    let value = read(&mut input)?;
    input.end()?;
    Ok(value)
}

pub(super) struct Input<'a>(&'a [u8]);
impl<'a> Input<'a> {
    fn take(&mut self, length: usize) -> Result<&'a [u8]> { let (head, tail) = self.0.split_at_checked(length).ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?; self.0 = tail; Ok(head) }
    fn byte(&mut self) -> Result<u8> {
        let (byte, tail) = self.0.split_first().ok_or_else(|| invalid("Truncated PostgreSQL binary value"))?;
        self.0 = tail;
        Ok(*byte)
    }
    fn i16(&mut self) -> Result<i16> { Ok(i16::from_be_bytes(self.take(2)?.try_into().map_err(invalid)?)) }
    fn i32(&mut self) -> Result<i32> { Ok(i32::from_be_bytes(self.take(4)?.try_into().map_err(invalid)?)) }
    fn i64(&mut self) -> Result<i64> { Ok(i64::from_be_bytes(self.take(8)?.try_into().map_err(invalid)?)) }

    fn end(&self) -> Result<()> {
        if !self.0.is_empty() { return Err(invalid("Trailing bytes in PostgreSQL binary value")); }
        Ok(())
    }

    pub(super) fn timestamp_micros(&mut self) -> Result<i64> {
        self.i64()?
            .checked_add(PG_EPOCH_MICROS)
            .ok_or_else(|| temporal_overflow("Timestamp exceeds Arrow microsecond range"))
    }

    pub(super) fn date_days(&mut self) -> Result<i32> {
        self.i32()?.checked_add(PG_EPOCH_DAYS).ok_or_else(|| invalid("Date exceeds Arrow Date32 range"))
    }

    pub(super) fn time_nanos(&mut self) -> Result<i64> {
        let micros = self.i64()?;
        if !(0..86_400_000_000).contains(&micros) { return Err(invalid("Time is outside a day")); }
        Ok(micros * 1000)
    }

    pub(super) fn interval_parts(&mut self) -> Result<(i32, i32, i64)> {
        let nanoseconds = self.i64()?.checked_mul(1000).ok_or_else(|| invalid("Interval overflow"))?;
        let days = self.i32()?;
        let months = self.i32()?;
        Ok((months, days, nanoseconds))
    }

    pub(super) fn uuid(&mut self) -> Result<[u8; 16]> {
        self.take(16)?.try_into().map_err(invalid)
    }
}
