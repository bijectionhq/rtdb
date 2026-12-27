#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![deny(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types))]
#![cfg_attr(not(test), deny(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod argument_step;
mod binary;
mod bind;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod codec_step;
pub mod copy_input;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod copy_input_step;
pub mod copy_stream;
pub mod errors;
mod float_array;
mod numeric;
mod output;
mod text;
pub mod transit;

pub use output::{ArrowWrite, CellEncoder, Format, SessionEnvironment, encode, encode_arrow, encode_error, encode_timestamp, encode_value, integer_in_range, write_arrow_cell};
use rtdb_value::pg_type::PgType;
pub use text::{read_text, read_text_column};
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
    if argument_step::overdrawn(value.retained_bytes()?, reservation.bytes()) { return Err(size_error()); }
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
    let charge = memory.reserve(decode_bound(bytes)?)?;
    let (field, array) = match bind::read_scalar(name, ty, format, bytes)? {
        Some(read) => read,
        None => read_common(name, ty, format, bytes, &charge)?,
    };
    Ok((field, array, charge))
}

type Argument = (arrow_schema::Field, arrow_array::ArrayRef);

fn read_common(name: &str, ty: PgType, format: Format, bytes: &[u8], charge: &MemoryReservation) -> Result<Argument> {
    match argument_step::route(ty) {
        argument_step::Route::Numeric => read_number(format, bytes)?.into_arrow(name),
        argument_step::Route::Members => {
            let array = read_members(ty, format, bytes)?;
            Ok((arrow_schema::Field::new(name, array.data_type().clone(), false), array))
        }
        argument_step::Route::Column => read_column(name, ty, format, bytes, charge),
    }
}

fn read_number(format: Format, bytes: &[u8]) -> Result<numeric::Numeric> {
    match format {
        Format::Text => numeric::parse(std::str::from_utf8(bytes).map_err(invalid)?),
        Format::Binary => binary::read_numeric(bytes),
    }
}

fn read_members(ty: PgType, format: Format, bytes: &[u8]) -> Result<arrow_array::ArrayRef> {
    match format {
        Format::Text => text::read_array_argument(ty, std::str::from_utf8(bytes).map_err(invalid)?),
        Format::Binary => binary::read_array_argument(ty, bytes),
    }
}

fn read_column(name: &str, ty: PgType, format: Format, bytes: &[u8], charge: &MemoryReservation) -> Result<Argument> {
    let stated = argument_step::column_type(ty, format == Format::Text);
    match stated.and_then(|stated| stated.logical_type().map(|logical| (stated, logical))) {
        Some((stated, logical)) => {
            let field = rtdb_columnar::to_field(name, &logical)?;
            let array = read_cell(ty, stated, field.data_type(), format, bytes)?;
            Ok((field, array))
        }
        None => build_column(name, ty, format, bytes, charge),
    }
}

/// The one row of a column of the type `stated`, laid out as `layout`.
fn read_cell(
    ty: PgType, stated: PgType, layout: &arrow_schema::DataType, format: Format, bytes: &[u8],
) -> Result<arrow_array::ArrayRef> {
    use argument_step::Cell;
    use arrow_array::{BinaryArray, StringArray};

    match argument_step::cell_of(ty, format == Format::Text) {
        Cell::Floats => read_floats(ty, layout, format, bytes),
        Cell::Text => {
            let text = std::str::from_utf8(bytes).map_err(invalid)?;
            text::read_text_column(stated.descriptor().oid as u32, 1, |_| Ok(Some(text)))?
                .ok_or_else(|| invalid("A parameter type has no text decoder"))
        }
        Cell::Fixed(fixed) => read_fixed(fixed, bytes),
        Cell::Bytes => Ok(Arc::new(BinaryArray::from_vec(vec![bytes]))),
        Cell::Utf8 => Ok(Arc::new(StringArray::from(vec![std::str::from_utf8(bytes).map_err(invalid)?]))),
    }
}

fn read_floats(ty: PgType, layout: &arrow_schema::DataType, format: Format, bytes: &[u8]) -> Result<arrow_array::ArrayRef> {
    let arrow_schema::DataType::List(item) = layout else { return Err(invalid("A float array needs a list layout")) };
    Ok(Arc::new(float_array::read(ty, format, bytes, Arc::clone(item))?))
}

fn read_fixed(fixed: argument_step::Fixed, bytes: &[u8]) -> Result<arrow_array::ArrayRef> {
    use argument_step::Fixed;
    use arrow_array::{BooleanArray, Float32Array, Float64Array, Int16Array, Int32Array, Int64Array};

    let array: arrow_array::ArrayRef = match fixed {
        Fixed::Int2 => Arc::new(Int16Array::from(vec![i16::from_be_bytes(fixed_binary(bytes)?)])),
        Fixed::Int4 => Arc::new(Int32Array::from(vec![i32::from_be_bytes(fixed_binary(bytes)?)])),
        Fixed::Int8 => Arc::new(Int64Array::from(vec![i64::from_be_bytes(fixed_binary(bytes)?)])),
        Fixed::Float4 => Arc::new(Float32Array::from(vec![f32::from_be_bytes(fixed_binary(bytes)?)])),
        Fixed::Float8 => Arc::new(Float64Array::from(vec![f64::from_be_bytes(fixed_binary(bytes)?)])),
        Fixed::Bool => Arc::new(BooleanArray::from(vec![read_bool(bytes)?])),
    };
    Ok(array)
}

fn read_bool(bytes: &[u8]) -> Result<bool> {
    let [byte] = fixed_binary::<1>(bytes)?;
    codec_step::binary_bool_decode(byte).ok_or_else(|| invalid("Invalid binary boolean value"))
}

/// The column of a value whose layout only the value itself gives.
fn build_column(name: &str, ty: PgType, format: Format, bytes: &[u8], charge: &MemoryReservation) -> Result<Argument> {
    let value = read_value(ty, format, bytes)?;
    if argument_step::overdrawn(value.retained_bytes()?, charge.bytes()) { return Err(size_error()); }
    let logical = value.logical_type();
    let built = rtdb_columnar::build_funded_column(&logical, std::slice::from_ref(&value), charge.budget())?;
    Ok((rtdb_columnar::to_field(name, &logical)?, Arc::clone(built.array())))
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
