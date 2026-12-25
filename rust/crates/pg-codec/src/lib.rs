#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

mod binary;
mod bind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_step;
pub mod errors;
mod float_array;
mod interval;
mod numeric;
mod output;
pub mod pg_type;
mod text;

pub use output::{ArrowWrite, CellEncoder, Format, SessionEnvironment, encode, encode_arrow, encode_error, encode_timestamp, encode_value, integer_in_range, write_arrow_cell};
pub use pg_type::{PgType, PgTypeDescriptor};
pub use text::{read_text, read_text_column, visit_array};
pub use text::{read_tstzrange, text_value_reader, tstzrange_field};

use std::sync::Arc;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_value::{error::{Anomaly, Result}, value::Value};
pub(crate) use crate::errors::{LIST_OFFSET_OVERFLOW, invalid, size_error};

pub struct DecodedValue { value: Value, _reservation: Arc<MemoryReservation> }
impl DecodedValue {
    pub fn value(&self) -> &Value { &self.value }
    /// Keep the returned reservation alive until the value is dropped or adopted by another charged owner.
    pub fn into_parts(self) -> (Value, Arc<MemoryReservation>) { (self.value, self._reservation) }
}

pub struct EncodedValue { bytes: Vec<u8>, _reservation: Arc<MemoryReservation> }
impl EncodedValue {
    pub fn as_slice(&self) -> &[u8] { &self.bytes }
}

/// Reserves before decoding; the returned owner covers the value, excluding the borrowed input bytes.
pub fn decode(ty: PgType, format: Format, bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<DecodedValue> {
    let reservation = memory.reserve(decode_bound(bytes)?)?;
    let value = read_value(ty, format, bytes)?;
    if value.retained_bytes()? > reservation.bytes() { return Err(size_error()); }
    Ok(DecodedValue { value, _reservation: reservation })
}

/// Decodes a value under the caller's reservation for the input and the decoded value.
pub fn read_value(ty: PgType, format: Format, bytes: &[u8]) -> Result<Value> {
    match (format, ty) {
        (Format::Text, PgType::Float4s | PgType::Float8s) => float_array::read_value(ty, format, bytes),
        (Format::Text, PgType::Float4) => bind::float32(std::str::from_utf8(bytes).map_err(invalid)?).map(Value::F32),
        (Format::Text, PgType::Float8) => bind::float64(std::str::from_utf8(bytes).map_err(invalid)?).map(Value::F64),
        (Format::Text, _) => text::read_text(ty.descriptor().oid as u32, std::str::from_utf8(bytes).map_err(invalid)?),
        (Format::Binary, _) => binary::read(ty, bytes),
    }
}

fn decode_bound(bytes: &[u8]) -> Result<usize> {
    let structural = bytes.iter().filter(|byte| matches!(byte, b'[' | b'{' | b',' | b':')).count();
    codec_step::decode_reservation_bound(bytes.len(), structural).ok_or_else(size_error)
}

/// Decodes a single Bind argument and keeps its array covered until the portal adopts it.
pub fn decode_argument(
    name: &str, ty: PgType, format: Format, bytes: &[u8], memory: &Arc<MemoryBudget>,
) -> Result<(arrow_schema::Field, arrow_array::ArrayRef, Arc<MemoryReservation>)> {
    use arrow_array::{ArrayRef, BinaryArray, BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array, StringArray};
    use arrow_schema::DataType;

    let mut charge = memory.reserve(decode_bound(bytes)?)?;
    if let Some((field, array)) = bind::read_scalar(name, ty, format, bytes)? {
        return Ok((field, array, charge));
    }
    match ty {
        PgType::Numeric => {
            let value = match format {
                Format::Text => numeric::parse(std::str::from_utf8(bytes).map_err(invalid)?)?,
                Format::Binary => binary::read_numeric(bytes)?,
            };
            let (field, array) = value.into_arrow(name)?;
            return Ok((field, array, charge));
        }
        PgType::Int4s | PgType::Int8s | PgType::Texts => {
            let array = match format {
                Format::Text => text::read_array_argument(ty, std::str::from_utf8(bytes).map_err(invalid)?)?,
                Format::Binary => binary::read_array_argument(ty, bytes)?,
            };
            return Ok((arrow_schema::Field::new(name, array.data_type().clone(), false), array, charge));
        }
        _ => {}
    }
    let fixed_type = match (format, ty) {
        (_, PgType::Default | PgType::Null | PgType::Text | PgType::VarChar | PgType::Keyword) => PgType::Text.logical_type(),
        (_, PgType::Int2 | PgType::Int4 | PgType::Int8 | PgType::Float4 | PgType::Float8 | PgType::Bool
            | PgType::Float4s | PgType::Float8s) | (Format::Binary, PgType::Bytes) => ty.logical_type(),
        _ => None,
    };
    let (field, array) = if let Some(logical) = fixed_type {
        let field = rtdb_columnar::to_field(name, &logical)?;
        let array: ArrayRef = match (format, ty) {
            (_, PgType::Float4s | PgType::Float8s) => {
                let DataType::List(item) = field.data_type() else { return Err(invalid("A float array needs a list layout")) };
                Arc::new(float_array::read(ty, format, bytes, Arc::clone(item))?)
            }
            (Format::Text, _) => {
                let text = std::str::from_utf8(bytes).map_err(invalid)?;
                text::read_text_column(if PgType::Text.logical_type().as_ref() == Some(&logical) { 25 } else { ty.descriptor().oid as u32 }, 1, |_| Ok(Some(text)))?
                    .ok_or_else(|| invalid("A parameter type has no text decoder"))?
            }
            (Format::Binary, PgType::Int2) => Arc::new(Int16Array::from(vec![i16::from_be_bytes(fixed_binary(bytes)?)])),
            (Format::Binary, PgType::Int4) => Arc::new(Int32Array::from(vec![i32::from_be_bytes(fixed_binary(bytes)?)])),
            (Format::Binary, PgType::Int8) => Arc::new(Int64Array::from(vec![i64::from_be_bytes(fixed_binary(bytes)?)])),
            (Format::Binary, PgType::Float4) => Arc::new(Float32Array::from(vec![f32::from_be_bytes(fixed_binary(bytes)?)])),
            (Format::Binary, PgType::Float8) => Arc::new(Float64Array::from(vec![f64::from_be_bytes(fixed_binary(bytes)?)])),
            (Format::Binary, PgType::Bool) => {
                let [byte] = fixed_binary::<1>(bytes)?;
                let value = codec_step::binary_bool_decode(byte).ok_or_else(|| invalid("Invalid binary boolean value"))?;
                Arc::new(BooleanArray::from(vec![value]))
            }
            (Format::Binary, PgType::Bytes) => Arc::new(BinaryArray::from_vec(vec![bytes])),
            (Format::Binary, _) => Arc::new(StringArray::from(vec![std::str::from_utf8(bytes).map_err(invalid)?])),
        };
        (field, array)
    } else {
        let value = match format {
            Format::Text => text::read_text(ty.descriptor().oid as u32, std::str::from_utf8(bytes).map_err(invalid)?)?,
            Format::Binary => binary::read(ty, bytes)?,
        };
        if value.retained_bytes()? > charge.bytes() { return Err(size_error()); }
        let logical = value.logical_type();
        let values = std::slice::from_ref(&value);
        let built = rtdb_columnar::build_funded_column(&logical, values, charge.budget())?;
        (rtdb_columnar::to_field(name, &logical)?, Arc::clone(built.array()))
    };
    Ok((field, array, charge))
}

fn array_argument(child: arrow_array::ArrayRef) -> Result<arrow_array::ArrayRef> {
    use arrow_array::{ListArray, NullArray};
    use arrow_buffer::OffsetBuffer;
    use arrow_schema::{DataType, Field};

    let len = child.len();
    let end = i32::try_from(len).map_err(|_| Anomaly::from_code(LIST_OFFSET_OVERFLOW, "List children exceed i32 offsets"))?;
    let (field, child) = if child.null_count() == len {
        (Field::new("$data$", DataType::Null, len != 0), Arc::new(NullArray::new(len)) as arrow_array::ArrayRef)
    } else {
        (Field::new("$data$", child.data_type().clone(), child.null_count() != 0), child)
    };
    Ok(Arc::new(ListArray::try_new(Arc::new(field), OffsetBuffer::new(vec![0, end].into()), child, None).map_err(invalid)?))
}

fn fixed_binary<const N: usize>(bytes: &[u8]) -> Result<[u8; N]> {
    match codec_step::fixed_binary_check(bytes.len(), N) {
        codec_step::BinaryLengthVerdict::Truncated => Err(invalid("Truncated PostgreSQL binary value")),
        codec_step::BinaryLengthVerdict::Trailing => Err(invalid("Trailing bytes in PostgreSQL binary value")),
        codec_step::BinaryLengthVerdict::Exact => bytes.try_into().map_err(|_| invalid("Trailing bytes in PostgreSQL binary value")),
    }
}
