#[path = "binary_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod binary_step;

use std::{io::Write, sync::Arc};

use arrow_array::{ArrayRef, builder::StringBuilder, types::{Int32Type, Int64Type}};
use arrow_buffer::i256;
use num_bigint::BigInt;
use num_traits::Zero;
use {rtdb_storage_encoding::{byte_reader::{Misread, Reader}, logical::TimeUnit, value::Value}, rtdb_value::error::{Anomaly, Result}};
use super::PgType;
use super::{arrays::BinaryElements, codec_step};
use super::errors::{
    UNSUPPORTED_BINARY_TYPE, UNSUPPORTED_JSONB_VERSION, invalid, numeric_overflow, size_error,
    temporal_overflow,
};
use super::numeric::Numeric;
use super::wire::write_bytes;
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
        PgType::Float4s | PgType::Float8s => super::text::float_array::read_value(ty, super::Format::Binary, bytes),
        _ => {
            let element = ty.descriptor().element_oid.and_then(PgType::from_oid)
                .ok_or_else(|| invalid("Unsupported binary array element type"))?;
            let elements = BinaryElements::read(bytes, ty)?;
            let mut values = Vec::new();
            values.try_reserve_exact(elements.count()).map_err(|_| size_error())?;
            elements.visit(|bytes| {
                values.push(bytes.map_or(Ok(Value::Null), |bytes| read(element, bytes))?);
                Ok(())
            })?;
            Ok(Value::list(values))
        }
    }
}

fn read_document(ty: PgType, bytes: &[u8]) -> Result<Value> {
    if ty != PgType::Jsonb { return super::text::read_typed(ty, utf8(bytes)?); }
    let mut input = Input(Reader::new(bytes));
    if input.byte()? != 1 { return Err(Anomaly::from_code(UNSUPPORTED_JSONB_VERSION, "Unsupported binary jsonb version")); }
    super::text::read_typed(PgType::Json, utf8(input.0.left())?)
}

fn boolean(input: &mut Input<'_>) -> Result<bool> {
    codec_step::binary_bool_decode(input.byte()?).ok_or_else(|| invalid("Invalid binary boolean value"))
}

pub(crate) fn read_array_argument(ty: PgType, bytes: &[u8]) -> Result<ArrayRef> {
    let elements = || BinaryElements::read(bytes, ty);
    let child: ArrayRef = match ty {
        PgType::Int4s => Arc::new(elements()?.primitive::<Int32Type>(|bytes| super::fixed_binary(bytes).map(i32::from_be_bytes))?),
        PgType::Int8s => Arc::new(elements()?.primitive::<Int64Type>(|bytes| super::fixed_binary(bytes).map(i64::from_be_bytes))?),
        PgType::Texts => {
            let elements = elements()?;
            let payload = elements.payload_bytes();
            i32::try_from(payload).map_err(invalid)?;
            let mut builder = StringBuilder::with_capacity(elements.count(), payload);
            elements.visit(|bytes| {
                builder.append_option(bytes.map(utf8).transpose()?);
                Ok(())
            })?;
            Arc::new(builder.finish())
        }
        _ => return Err(invalid("Unsupported binary array type")),
    };
    super::array_argument(child)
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
    let has_nonzero = scale < 0 && unscaled.iter().any(|byte| *byte != 0);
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

fn numeric_coefficient(unscaled: &[u8]) -> Result<i256> {
    let sign = if unscaled.first().is_some_and(|byte| *byte >= 128) { 0xff } else { 0 };
    let mut bytes = [sign; 32];
    let start = bytes.len().checked_sub(unscaled.len()).ok_or_else(|| invalid("Numeric coefficient exceeds 256 bits"))?;
    bytes.get_mut(start..).ok_or_else(size_error)?.copy_from_slice(unscaled);
    Ok(i256::from_be_bytes(bytes))
}

fn prepend_word(room: &mut [u8], word: [u8; 2]) -> Result<&mut [u8]> {
    let (rest, place) = room.split_last_chunk_mut::<2>().ok_or_else(size_error)?;
    *place = word;
    Ok(rest)
}

fn magnitude64(coefficient: i256) -> Option<u64> {
    u64::try_from(coefficient.to_i128()?.unsigned_abs()).ok()
}

/// A split fractional group is present even when its value is zero.
fn significant_groups(mut room: &mut [u8], mut value: u64) -> Result<&mut [u8]> {
    loop {
        room = prepend_word(room, ((value % 10_000) as u16).to_be_bytes())?;
        value /= 10_000;
        if value == 0 { return Ok(room); }
    }
}

/// Write the lowest group at the end of the buffer, returning the space still free for the header.
/// Divide signed values toward zero so even the minimum coefficient never needs a positive counterpart.
fn digit_groups(mut room: &mut [u8], mut coefficient: i256, scale: i32) -> Result<&mut [u8]> {
    let partial = match step::leading(scale) {
        Leading::Split { low, lift } => Some((low, lift)),
        Leading::Raise(places) if places != 0 && coefficient != i256::ZERO => Some((4 - places, places)),
        Leading::Raise(_) | Leading::Whole => None,
    };
    if let Some((low, lift)) = partial {
        let factor = 10u64.pow(lift);
        if let Some(aligned) = magnitude64(coefficient).and_then(|value| value.checked_mul(factor)) {
            return significant_groups(room, aligned);
        }
        let divisor = i256::from_i128(10i128.pow(low));
        let (whole, last) = coefficient.checked_div_rem(divisor).ok_or_else(size_error)?;
        let group = u16::try_from(last.as_i128().unsigned_abs() * u128::from(factor)).map_err(invalid)?;
        room = prepend_word(room, group.to_be_bytes())?;
        coefficient = whole;
    }
    // Above u64::MAX the quotient is nonzero, so every wide division supplies four full groups.
    let divisor = i256::from_i128(10_000_000_000_000_000);
    while coefficient != i256::ZERO {
        if let Some(value) = magnitude64(coefficient) {
            return significant_groups(room, value);
        }
        let (whole, last) = coefficient.checked_div_rem(divisor).ok_or_else(size_error)?;
        let mut block = u64::try_from(last.as_i128().unsigned_abs()).map_err(invalid)?;
        for _ in 0..4 {
            room = prepend_word(room, ((block % 10_000) as u16).to_be_bytes())?;
            block /= 10_000;
        }
        coefficient = whole;
    }
    Ok(room)
}

/// Four header words and at most twenty groups for 77 coefficient digits and up to three alignment zeros.
const NUMERIC_PREFIX: usize = 8 + 20 * 2;

struct NumericPayload {
    prefix: [u8; NUMERIC_PREFIX],
    start: usize,
    zero_groups: usize,
    len: usize,
}

impl NumericPayload {
    fn new(unscaled: &[u8], scale: i32) -> Result<Self> {
        numeric_allocation_bound(unscaled, scale)?;
        let signed = numeric_coefficient(unscaled)?;
        let sign = step::sign_word(signed > i256::ZERO);
        let fraction_groups = step::fraction_groups(scale)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric scale overflow"))?;
        let zero_groups = step::zero_groups(scale, signed == i256::ZERO);
        let mut prefix = [0; NUMERIC_PREFIX];
        let mut room = digit_groups(&mut prefix, signed, scale)?;
        let digits = (NUMERIC_PREFIX - room.len()) / 2;
        let (groups, len) = step::payload_size(digits, zero_groups).ok_or_else(size_error)?;
        let count = step::count_word(groups)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric digit count exceeds i16"))?;
        let dscale = step::scale_word(scale)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric scale exceeds i16"))?;
        let weight = step::weight_word(count, fraction_groups)
            .ok_or_else(|| numeric_overflow("PostgreSQL binary numeric weight exceeds i16"))?;
        for word in [dscale, sign, weight, count] {
            room = prepend_word(room, word.to_be_bytes())?;
        }
        let start = room.len();
        Ok(Self { prefix, start, zero_groups, len })
    }

    fn write_to(&self, output: &mut impl Write) -> Result<()> {
        write_bytes(output, self.prefix.get(self.start..).ok_or_else(size_error)?)?;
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn binary_arrays_size_only_from_checked_headers_and_keep_masked_slots_zero() {
        use arrow_array::{Array, cast::AsArray};
        let frame = |words: &[i32]| words.iter().flat_map(|w| w.to_be_bytes()).collect::<Vec<_>>();
        let bytes = frame(&[1, 1, 20, 3, -2, -1, 8, i32::MIN, 7, -1]);
        let elements = BinaryElements::read(&bytes, PgType::Int8s).unwrap();
        assert_eq!((elements.count(), elements.payload_bytes()), (3, 8));
        let array = read_array_argument(PgType::Int8s, &bytes).unwrap();
        let list = array.as_list::<i32>();
        let values = list.values().as_primitive::<Int64Type>();
        assert_eq!(list.value_offsets(), &[0, 3]);
        assert_eq!(values.values().as_ref(), &[0, i64::MIN + 7, 0]);
        assert_eq!(values.iter().collect::<Vec<_>>(), [None, Some(i64::MIN + 7), None]);
        let reference = Value::list(vec![Value::Null, Value::I64(i64::MIN + 7), Value::Null]);
        assert_eq!(read(PgType::Int8s, &bytes).unwrap(), reference);

        let bytes = frame(&[1, 1, 23, 2, 1, -1, -1]);
        let array = read_array_argument(PgType::Int4s, &bytes).unwrap();
        let child = array.as_list::<i32>().values();
        assert_eq!(child.data_type(), &arrow_schema::DataType::Null);
        assert_eq!(child.len(), 2);
        let bytes = frame(&[1, 1, 25, 3, 1, 0, -1, 4, i32::from_be_bytes(*b"NULL")]);
        let elements = BinaryElements::read(&bytes, PgType::Texts).unwrap();
        assert_eq!((elements.count(), elements.payload_bytes()), (3, 4));
        let array = read_array_argument(PgType::Texts, &bytes).unwrap();
        let text = array.as_list::<i32>().values().as_string::<i32>();
        assert_eq!(text.value_offsets(), &[0, 0, 0, 4]);
        assert!(text.is_null(1));
        assert_eq!(text.value(2), "NULL");
    }

    #[test]
    fn binary_array_header_and_element_refusals_agree_for_values_and_bind() {
        for (ty, words) in [
            (PgType::Int4s, vec![1, 1, 23, i32::MAX, 0, -1]),
            (PgType::Int4s, vec![1, 1, 23, 1, 1, 3, 7]),
            (PgType::Int8s, vec![1, 1, 20, 1, 1, 8, 0]),
            (PgType::Texts, vec![1, 0, 25, 1, 1, -1]),
            (PgType::Texts, vec![1, 2, 25, 1, 1, 0]),
            (PgType::Texts, vec![1, 1, 25, 1, 1, 0, 0]),
        ] {
            let bytes = words.into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>();
            let refused = read(ty, &bytes).unwrap_err();
            assert_eq!(read_array_argument(ty, &bytes).unwrap_err(), refused);
        }
    }

    #[test]
    fn binary_numerics_fit_the_significant_groups_of_every_width_and_alignment() {
        for bytes in [
            0i32.to_be_bytes().to_vec(),
            i32::MIN.to_be_bytes().to_vec(),
            i64::MIN.to_be_bytes().to_vec(),
            i64::MAX.to_be_bytes().to_vec(),
            i128::from(u64::MAX / 1000).to_be_bytes().to_vec(),
            (-i128::from(u64::MAX / 1000 + 1)).to_be_bytes().to_vec(),
            i128::from(u64::MAX).to_be_bytes().to_vec(),
            (i128::from(u64::MAX) + 1).to_be_bytes().to_vec(),
            i128::MIN.to_be_bytes().to_vec(),
            100_000_000_000_000_000_000_000_000_000_001i128.to_be_bytes().to_vec(),
            i256::MAX.to_be_bytes().to_vec(),
            i256::MIN.to_be_bytes().to_vec(),
        ] {
            let signed = BigInt::from_signed_bytes_be(&bytes);
            for scale in [-17i32, -4, -3, -2, -1, 0, 1, 2, 3, 4, 5, 129, 32_767] {
                let encoded = numeric_write(&bytes, scale).unwrap();
                let words = encoded.chunks_exact(2)
                    .map(|pair| i16::from_be_bytes(pair.try_into().unwrap())).collect::<Vec<_>>();
                let [count, weight, sign, dscale, digits @ ..] = words.as_slice() else { panic!("short header") };
                let fraction = (scale.max(0) + 3) / 4;
                let padding = (4 * fraction - scale) as u32;
                let magnitude = signed.magnitude() * num_bigint::BigUint::from(10u8).pow(padding);
                let expected = if signed.is_zero() {
                    usize::from(scale > 0 && scale % 4 != 0)
                } else {
                    magnitude.to_str_radix(10).len().div_ceil(4)
                };
                assert_eq!(digits.len(), expected, "{signed} at scale {scale}");
                assert_eq!(usize::try_from(*count).unwrap(), expected);
                assert_eq!(i32::from(*weight), i32::from(*count) - fraction - 1);
                assert_eq!(*sign, if signed > BigInt::zero() { 0 } else { 0x4000 });
                assert_eq!(i32::from(*dscale), scale.max(0));
                let actual = digits.iter().fold(num_bigint::BigUint::zero(), |value, &digit| {
                    assert!((0..10_000).contains(&digit));
                    value * 10_000u32 + digit as u32
                });
                assert_eq!(actual, magnitude, "{signed} at scale {scale}");
                assert!(encoded.len() <= numeric_allocation_bound(&bytes, scale).unwrap());
            }
        }
    }

    #[test]
    fn numeric_prefix_keeps_all_significant_groups_in_one_write_and_streams_the_zero_tail() {
        #[derive(Default)]
        struct Writes(Vec<usize>);
        impl Write for Writes {
            fn write(&mut self, data: &[u8]) -> std::io::Result<usize> {
                if !self.0.is_empty() { assert!(data.iter().all(|&byte| byte == 0)); }
                self.0.push(data.len());
                Ok(data.len())
            }
            fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
        }
        let mut writes = Writes::default();
        write_numeric(&i256::MIN.to_be_bytes(), -3, &mut writes).unwrap();
        assert_eq!(writes.0, [48]);
        let mut writes = Writes::default();
        write_numeric(&(-1i32).to_be_bytes(), -4101, &mut writes).unwrap();
        assert_eq!(writes.0, [10, 2048, 2]);
        let mut writes = Writes::default();
        for scale in [i32::MIN, -131_072, 32_768, i32::MAX] {
            assert!(write_numeric(&1i32.to_be_bytes(), scale, &mut writes).is_err());
            assert!(writes.0.is_empty());
        }
    }
}
