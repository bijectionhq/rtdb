#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use arrow_array::{
    BinaryArray, BooleanArray, FixedSizeBinaryArray, Float16Array, Float32Array, Float64Array,
    Int8Array, Int16Array, Int32Array, Int64Array, StringArray, UInt8Array, UInt16Array, UInt32Array, UInt64Array,
    cast::AsArray,
    types::{
        Float16Type, Float32Type, Float64Type, Int8Type, Int16Type, Int32Type, Int64Type,
        UInt8Type, UInt16Type, UInt32Type, UInt64Type,
    },
};
use arrow_buffer::NullBuffer;
use arrow_schema::{DataType, UnionMode};
use rtdb_columnar::ArrowCell;
use rtdb_storage_encoding::decimal_arrow::{DecimalParameters, decimal_coefficient_display};
use rtdb_storage_encoding::logical::{ListKind, LogicalType};

use super::{
    Anomaly, ArrayElement, ArrayWriter, EncodedValue, Format, JSON_ENCODE, MemoryBudget, MemoryReservation,
    PgType, Result, SessionEnvironment, TemporalText, TextDialect, Value, Write, array_element_type,
    array_payload, date_binary, encode, invalid, nanos, size_error, time_binary,
    unsupported, write_bytes,
    write_error, write_integer, write_json, write_range, write_timestamp,
};
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod arrow_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod elements;
mod scalar;
use arrow_step::{Stored, Wanted};
use elements::{FlatElements, typed_numeric_element};
pub(in crate::codec) use scalar::{TemporalTags, temporal_text};
use scalar::{json_integer, range_bounds, write_scalar};

/// One writer's scratch for a run of cells on the same budget.
/// The caller covers the small float buffer alongside its row encoders.
pub struct CellScratch<'a> {
    memory: &'a Arc<MemoryBudget>,
    pub(crate) float: String,
    workspace: Option<MemoryReservation>,
}

impl<'a> CellScratch<'a> {
    pub fn new(memory: &'a Arc<MemoryBudget>) -> Self {
        Self { memory, float: String::new(), workspace: None }
    }

    /// Keep a private reservation control, releasing its entire charge after each write.
    fn with_workspace<T>(&mut self, bytes: usize, write: impl FnOnce(&mut String) -> Result<T>) -> Result<T> {
        let lease = match &mut self.workspace {
            Some(lease) => {
                lease.cover(bytes)?;
                lease
            }
            slot @ None => {
                let lease = Arc::try_unwrap(self.memory.reserve(bytes)?).map_err(|_| size_error())?;
                slot.insert(lease)
            }
        };
        let result = write(&mut self.float);
        lease.settle_to(0)?;
        result
    }
}

/// PostgreSQL type, format and logical interpretation of a result column.
pub struct CellEncoder<'a> {
    ty: PgType,
    format: Format,
    logical: &'a LogicalType,
    environment: &'a SessionEnvironment,
}

impl<'a> CellEncoder<'a> {
    pub fn new(
        ty: PgType,
        format: Format,
        logical: &'a LogicalType,
        environment: &'a SessionEnvironment,
    ) -> Self {
        Self {
            ty: resolved(ty, environment),
            format,
            logical,
            environment,
        }
    }

    pub fn pg_type(&self) -> PgType {
        self.ty
    }

    pub fn format(&self) -> Format {
        self.format
    }

    /// Writes an Arrow cell's PostgreSQL wire payload (without length prefix) into `output`.
    /// Returns `Ok(false)` for SQL NULL (leaving `output` untouched) and `Ok(true)` when bytes were written.
    pub fn write_cell(
        &self,
        cell: ArrowCell<'_>,
        scratch: &mut CellScratch<'_>,
        output: &mut impl Write,
    ) -> Result<bool> {
        match write_arrow_cell(self.ty, self.format, cell, self.environment, scratch, output)? {
            ArrowWrite::Written => Ok(true),
            ArrowWrite::Null => Ok(false),
            ArrowWrite::Unsupported => {
                match write_primitive_cell(
                    self.ty,
                    self.format,
                    cell.field,
                    cell.array,
                    cell.row,
                    &mut scratch.float,
                    output,
                )? {
                    ArrowWrite::Written => Ok(true),
                    ArrowWrite::Null => Ok(false),
                    ArrowWrite::Unsupported => {
                        match encode_arrow(
                            self.ty,
                            self.format,
                            self.logical,
                            cell,
                            self.environment,
                            scratch.memory,
                        )? {
                            None => Ok(false),
                            Some(encoded) => {
                                write_bytes(output, encoded.as_slice())?;
                                Ok(true)
                            }
                        }
                    }
                }
            }
        }
    }
}

/// The type that a column is sent as, where its reader left that to the session.
fn resolved(ty: PgType, environment: &SessionEnvironment) -> PgType {
    if ty == PgType::Default { environment.fallback() } else { ty }
}

fn write_primitive_cell(
    ty: PgType,
    format: Format,
    field: &arrow_schema::Field,
    array: &dyn arrow_array::Array,
    row: usize,
    float: &mut String,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    if let DataType::Union(fields, UnionMode::Dense) = array.data_type() {
        if arrow_step::is_annotated(!field.metadata().is_empty(), false) {
            return Ok(ArrowWrite::Unsupported);
        }
        return write_active_child(ty, format, fields, array, row, float, output);
    }
    let Some(column) = PrimitiveColumn::bind(ty, format, field, array) else {
        return Ok(ArrowWrite::Unsupported);
    };
    if column.emit(row, float, |payload| payload.write_to(output))? {
        Ok(ArrowWrite::Written)
    } else {
        Ok(ArrowWrite::Null)
    }
}

/// Writes the cell that the row of a dense union names.
fn write_active_child(
    ty: PgType,
    format: Format,
    fields: &arrow_schema::UnionFields,
    array: &dyn arrow_array::Array,
    row: usize,
    float: &mut String,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    let union = array
        .as_any()
        .downcast_ref::<arrow_array::UnionArray>()
        .ok_or_else(|| invalid("Invalid result union"))?;
    let tag = union.type_id(row);
    let child = fields
        .iter()
        .find_map(|(id, field)| (id == tag).then_some(field))
        .ok_or_else(|| invalid("Result union has no active field"))?;
    write_primitive_cell(
        ty,
        format,
        child,
        union.child(tag).as_ref(),
        union.value_offset(row),
        float,
        output,
    )
}

fn stored_as(field: &arrow_schema::Field, data_type: &DataType) -> Stored {
    match data_type {
        DataType::Null => Stored::Null,
        DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64 => Stored::Integer,
        DataType::Float16 | DataType::Float32 | DataType::Float64 => Stored::Float,
        DataType::Boolean => Stored::Boolean,
        DataType::Utf8 => Stored::Text,
        DataType::Binary => Stored::Bytes,
        DataType::FixedSizeBinary(size) => fixed_as(field, *size),
        _ => Stored::Other,
    }
}

fn fixed_as(field: &arrow_schema::Field, size: i32) -> Stored {
    if size == 16 && field.extension_type_name() == Some(rtdb_storage_encoding::extension::ExtensionType::Uuid.name()) {
        Stored::Uuid
    } else {
        Stored::FixedBytes
    }
}

fn wanted_as(ty: PgType) -> Wanted {
    match ty {
        PgType::Int2 | PgType::Int4 | PgType::Int8 => Wanted::Integer,
        PgType::Float4 | PgType::Float8 => Wanted::Float,
        PgType::Bool => Wanted::Boolean,
        PgType::Text | PgType::VarChar | PgType::Keyword => Wanted::Text,
        PgType::Bytes => Wanted::Bytes,
        PgType::Uuid => Wanted::Uuid,
        _ => Wanted::Other,
    }
}

/// A physical column whose interpretation and downcast hold for every row of this batch.
pub(crate) struct PrimitiveColumn<'a> {
    ty: PgType,
    format: Format,
    nulls: Option<&'a NullBuffer>,
    values: Values<'a>,
}

#[derive(Clone, Copy)]
enum Values<'a> {
    Null,
    Int8(&'a Int8Array),
    Int16(&'a Int16Array),
    Int32(&'a Int32Array),
    Int64(&'a Int64Array),
    UInt8(&'a UInt8Array),
    UInt16(&'a UInt16Array),
    UInt32(&'a UInt32Array),
    UInt64(&'a UInt64Array),
    Float16(&'a Float16Array),
    Float32(&'a Float32Array),
    Float64(&'a Float64Array),
    Boolean(&'a BooleanArray),
    Text(&'a StringArray),
    Bytes(&'a BinaryArray),
    FixedBytes(&'a FixedSizeBinaryArray),
    Uuid(&'a FixedSizeBinaryArray),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
impl<'a> PrimitiveColumn<'a> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Some(column) ==> column.ty == ty && column.format == format,
    ))]
    pub(crate) fn bind(
        ty: PgType, format: Format, field: &arrow_schema::Field, array: &'a dyn arrow_array::Array,
    ) -> Option<Self> {
        let stored = stored_as(field, array.data_type());
        if arrow_step::is_annotated(!field.metadata().is_empty(), matches!(stored, Stored::Uuid))
            || !arrow_step::fits(stored, wanted_as(ty), field.is_nullable())
        {
            return None;
        }
        let values = match stored {
            Stored::Null => Values::Null,
            Stored::Integer => match array.data_type() {
                DataType::Int8 => Values::Int8(array.as_primitive_opt::<Int8Type>()?),
                DataType::Int16 => Values::Int16(array.as_primitive_opt::<Int16Type>()?),
                DataType::Int32 => Values::Int32(array.as_primitive_opt::<Int32Type>()?),
                DataType::Int64 => Values::Int64(array.as_primitive_opt::<Int64Type>()?),
                DataType::UInt8 => Values::UInt8(array.as_primitive_opt::<UInt8Type>()?),
                DataType::UInt16 => Values::UInt16(array.as_primitive_opt::<UInt16Type>()?),
                DataType::UInt32 => Values::UInt32(array.as_primitive_opt::<UInt32Type>()?),
                DataType::UInt64 => Values::UInt64(array.as_primitive_opt::<UInt64Type>()?),
                _ => return None,
            },
            Stored::Float => match array.data_type() {
                DataType::Float16 => Values::Float16(array.as_primitive_opt::<Float16Type>()?),
                DataType::Float32 => Values::Float32(array.as_primitive_opt::<Float32Type>()?),
                DataType::Float64 => Values::Float64(array.as_primitive_opt::<Float64Type>()?),
                _ => return None,
            },
            Stored::Boolean => Values::Boolean(array.as_boolean_opt()?),
            Stored::Text => Values::Text(array.as_string_opt::<i32>()?),
            Stored::Bytes => Values::Bytes(array.as_binary_opt::<i32>()?),
            Stored::FixedBytes => Values::FixedBytes(array.as_any().downcast_ref::<FixedSizeBinaryArray>()?),
            Stored::Uuid => Values::Uuid(array.as_any().downcast_ref::<FixedSizeBinaryArray>()?),
            Stored::Other => return None,
        };
        Some(Self { ty, format, nulls: array.nulls(), values })
    }

    /// Lend the complete wire bytes where available. A null has no payload to send.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self.values is Null ==> out == Ok(false),
            out == Ok(false) ==> (self.values is Null || self.nulls is Some),
    ))]
    pub(crate) fn emit(
        &self, row: usize, scratch: &mut String, send: impl FnOnce(PrimitivePayload<'_>) -> Result<()>,
    ) -> Result<bool> {
        use PrimitivePayload::Bytes;

        if self.nulls.is_some_and(|nulls| nulls.is_null(row)) {
            return Ok(false);
        }
        let binary = self.format == Format::Binary;
        match self.values {
            Values::Null => return Ok(false),
            Values::Int8(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::Int16(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::Int32(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::Int64(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::UInt8(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::UInt16(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::UInt32(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::UInt64(a) => super::integer_payload(self.ty, self.format, i128::from(a.value(row)), send),
            Values::Float16(a) if self.ty == PgType::Float4 => float4(a.value(row).to_f32(), binary, scratch, send),
            Values::Float16(a) => float8(a.value(row).to_f64(), binary, scratch, send),
            Values::Float32(a) if self.ty == PgType::Float4 => float4(a.value(row), binary, scratch, send),
            Values::Float32(a) => float8(f64::from(a.value(row)), binary, scratch, send),
            Values::Float64(a) if self.ty == PgType::Float4 => float4(a.value(row) as f32, binary, scratch, send),
            Values::Float64(a) => float8(a.value(row), binary, scratch, send),
            Values::Boolean(a) => send(Bytes(&[super::output_w29_step::boolean_byte(binary, a.value(row))])),
            Values::Text(a) => send(Bytes(a.value(row).as_bytes())),
            Values::Bytes(a) => send(PrimitivePayload::bytea(a.value(row), binary)),
            Values::FixedBytes(a) => send(PrimitivePayload::bytea(a.value(row), binary)),
            Values::Uuid(a) if binary => send(Bytes(a.value(row))),
            Values::Uuid(a) => {
                let uuid = uuid::Uuid::from_slice(a.value(row)).map_err(invalid)?;
                send(Bytes(uuid.hyphenated().encode_lower(&mut uuid::Uuid::encode_buffer()).as_bytes()))
            }
        }?;
        Ok(true)
    }
}

/// Only decimal integers and hexadecimal bytea need a streaming text formatter.
pub(crate) enum PrimitivePayload<'a> {
    Bytes(&'a [u8]),
    Digits(i64),
    Hex(&'a [u8]),
}

impl<'a> PrimitivePayload<'a> {
    fn bytea(bytes: &'a [u8], binary: bool) -> Self {
        if binary { Self::Bytes(bytes) } else { Self::Hex(bytes) }
    }

    pub(crate) fn byte_len(&self) -> Result<usize> {
        match self {
            Self::Bytes(bytes) => Ok(bytes.len()),
            Self::Digits(integer) => {
                let digits = integer.unsigned_abs().checked_ilog10().map_or(1, |log| log as usize + 1);
                Ok(digits + usize::from(*integer < 0))
            }
            Self::Hex(bytes) => arrow_step::hex_bytes(bytes.len()).ok_or_else(size_error),
        }
    }

    pub(crate) fn write_to(self, output: &mut impl Write) -> Result<()> {
        match self {
            Self::Bytes(bytes) => write_bytes(output, bytes),
            Self::Digits(integer) => write!(output, "{integer}").map_err(write_error),
            Self::Hex(bytes) => write_hex(bytes, output),
        }
    }
}

fn float4(value: f32, binary: bool, scratch: &mut String, send: impl FnOnce(PrimitivePayload<'_>) -> Result<()>) -> Result<()> {
    if binary { return send(PrimitivePayload::Bytes(&value.to_be_bytes())); }
    send(PrimitivePayload::Bytes(super::float_text(f64::from(value), Some(value), scratch)))
}

fn float8(value: f64, binary: bool, scratch: &mut String, send: impl FnOnce(PrimitivePayload<'_>) -> Result<()>) -> Result<()> {
    if binary { return send(PrimitivePayload::Bytes(&value.to_be_bytes())); }
    send(PrimitivePayload::Bytes(super::float_text(value, None, scratch)))
}

/// Writes `bytes` as `bytea`, whose text is hexadecimal.
fn write_hex(bytes: &[u8], output: &mut impl Write) -> Result<()> {
    write_bytes(output, b"\\x")?;
    let mut chunk = [0u8; 64];
    for slice in bytes.chunks(32) {
        for (pair, byte) in chunk.as_chunks_mut::<2>().0.iter_mut().zip(slice) {
            *pair = [arrow_step::hex_digit(*byte, true), arrow_step::hex_digit(*byte, false)];
        }
        write_bytes(output, chunk.split_at(slice.len() * 2).0)?;
    }
    Ok(())
}

/// The bytes at `row` of a column of fixed width, or `refusal` where the array is none.
fn fixed_bytes<'a>(array: &'a dyn arrow_array::Array, row: usize, refusal: &str) -> Result<&'a [u8]> {
    let values = array.as_any().downcast_ref::<FixedSizeBinaryArray>().ok_or_else(|| invalid(refusal))?;
    Ok(values.value(row))
}

pub enum ArrowWrite {
    Unsupported,
    Null,
    Written,
}

/// Writes an Arrow cell's payload and leaves its length prefix to the caller.
/// Unsupported and null cells leave the writer untouched.
/// An error can leave a partial payload.
pub fn write_arrow_cell(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    environment: &SessionEnvironment,
    scratch: &mut CellScratch<'_>,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    let ty = resolved(ty, environment);
    let early = match ty {
        PgType::Transit => Some(ArrowWrite::Unsupported),
        PgType::Int4s | PgType::Int8s | PgType::Texts | PgType::Float4s | PgType::Float8s =>
            Some(write_arrow_array(ty, format, cell, scratch, output)?),
        PgType::Numeric => Some(write_arrow_numeric(format, cell, scratch, output)?),
        PgType::Keyword => write_keyword(cell, output)?,
        PgType::Int2 | PgType::Int4 | PgType::Int8 => write_other_integer(ty, format, cell, output)?,
        _ => None,
    };
    match early {
        Some(write) => Ok(write),
        None => write_rendered(ty, format, cell, environment, scratch, output),
    }
}

/// Whether the cell is stored as the text of a keyword.
fn is_keyword_text(cell: ArrowCell<'_>) -> bool {
    cell.field.data_type() == &DataType::Utf8
        && cell.field.extension_type_name() == Some(rtdb_storage_encoding::extension::ExtensionType::Keyword.name())
}

/// Writes the text of a keyword. `None` for a cell of another storage.
fn write_keyword(cell: ArrowCell<'_>, output: &mut impl Write) -> Result<Option<ArrowWrite>> {
    let cell = cell.physical()?;
    if !is_keyword_text(cell) {
        return Ok(None);
    }
    if cell.is_null()? {
        return Ok(Some(ArrowWrite::Null));
    }
    write_bytes(output, cell.array.as_string::<i32>().value(cell.row).as_bytes())?;
    Ok(Some(ArrowWrite::Written))
}

/// The standalone Arrow writer also accepts unsigned integers and integers inside unions and run-end encodings.
/// A bound primitive result column has already dealt with flat unsigned storage.
fn write_other_integer(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    output: &mut impl Write,
) -> Result<Option<ArrowWrite>> {
    if !matches!(cell.field.data_type(),
        DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            | DataType::RunEndEncoded(..) | DataType::Union(..)
    ) {
        return Ok(None);
    }
    let active = cell.physical()?;
    if !matches!(active.field.data_type(), DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
        | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64)
        || active.field.extension_type_name().is_some()
    {
        return Ok(None);
    }
    if active.is_null()? {
        return Ok(Some(ArrowWrite::Null));
    }
    let integer = json_integer(active).ok_or_else(|| invalid("Invalid result integer array"))?;
    write_integer(ty, format, integer, output)?;
    Ok(Some(ArrowWrite::Written))
}

/// Whether a value of this type is written from its Arrow cell by [`json_cell`] or [`write_scalar`].
fn is_rendered(ty: PgType) -> bool {
    matches!(
        ty,
        PgType::Json
            | PgType::JsonLd
            | PgType::Timestamp
            | PgType::TimestampTz
            | PgType::Date
            | PgType::Time
            | PgType::Interval
            | PgType::Duration
            | PgType::TsTzRange
            | PgType::Oid
            | PgType::RegClass
            | PgType::RegProc
    )
}

fn write_rendered(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    environment: &SessionEnvironment,
    scratch: &mut CellScratch<'_>,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    if !is_rendered(ty) {
        return Ok(ArrowWrite::Unsupported);
    }
    rtdb_columnar::estimate_read_cell_bytes(cell.field, cell.array, cell.row)?;
    if cell.is_null()? {
        return Ok(ArrowWrite::Null);
    }
    if matches!(ty, PgType::Json | PgType::JsonLd) {
        let mut json = JsonWriter { ld: ty == PgType::JsonLd, memory: Some(scratch.memory), float: &mut scratch.float };
        json_cell(cell, &mut json, output, 0)?;
    } else if !write_scalar(ty, format, cell.physical()?, environment, output)? {
        return Ok(ArrowWrite::Unsupported);
    }
    Ok(ArrowWrite::Written)
}

/// The bytes of a coefficient's declared width, at the end of its buffer.
fn coefficient(buffer: &[u8; 32], parameters: DecimalParameters) -> Result<&[u8]> {
    arrow_step::coefficient_start(buffer.len(), parameters.bit_width)
        .and_then(|start| buffer.get(start..))
        .ok_or_else(size_error)
}

/// Extend the signed physical width before spelling the coefficient into the caller's writer.
pub(in crate::codec) fn decimal_display(parameters: DecimalParameters, mut buffer: [u8; 32]) -> Option<impl std::fmt::Display> {
    let start = arrow_step::coefficient_start(buffer.len(), parameters.bit_width)?;
    let (extension, digits) = buffer.split_at_mut_checked(start)?;
    extension.fill(arrow_step::sign_byte(digits.first().copied()));
    Some(decimal_coefficient_display(buffer, parameters.scale))
}

fn write_arrow_numeric(
    format: Format,
    cell: ArrowCell<'_>,
    scratch: &mut CellScratch<'_>,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    if cell.is_null()? {
        return Ok(ArrowWrite::Null);
    }
    let Some((parameters, buffer)) = cell.decimal_coefficient()? else {
        return Ok(ArrowWrite::Unsupported);
    };
    match format {
        Format::Binary => {
            let coefficient = coefficient(&buffer, parameters)?;
            super::super::binary::numeric_allocation_bound(coefficient, parameters.scale)?;
            scratch.with_workspace(8192, |_| super::super::binary::write_numeric(coefficient, parameters.scale, output))?;
        }
        Format::Text => scratch.with_workspace(8192, |_| {
            let decimal = decimal_display(parameters, buffer).ok_or_else(size_error)?;
            write!(output, "{decimal}").map_err(write_error)
        })?,
    }
    Ok(ArrowWrite::Written)
}

pub fn encode_arrow(
    ty: PgType,
    format: Format,
    logical: &LogicalType,
    cell: ArrowCell<'_>,
    environment: &SessionEnvironment,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<EncodedValue>> {
    if cell.is_null()? {
        return Ok(None);
    }
    let ty = resolved(ty, environment);
    if ty == PgType::Numeric && let Some((parameters, buffer)) = cell.decimal_coefficient()? {
        return encode_numeric(format, parameters, buffer, memory);
    }
    if matches!(ty, PgType::Json | PgType::JsonLd) {
        return encode_json(cell, ty == PgType::JsonLd, memory);
    }
    if is_array_type(ty) && let Some(encoded) = encode_sequence(ty, format, cell, memory)? {
        return Ok(Some(encoded));
    }
    let _scratch = memory.reserve(rtdb_columnar::estimate_read_cell_bytes(cell.field, cell.array, cell.row)?)?;
    let value = rtdb_columnar::read_value_as(logical, cell.field, cell.array, cell.row)?;
    encode(ty, format, &value, environment, memory)
}

fn encode_numeric(
    format: Format,
    parameters: DecimalParameters,
    buffer: [u8; 32],
    memory: &Arc<MemoryBudget>,
) -> Result<Option<EncodedValue>> {
    if format == Format::Text {
        let decimal = decimal_display(parameters, buffer).ok_or_else(size_error)?;
        let reservation = memory.reserve(arrow_step::numeric_bytes(0).ok_or_else(size_error)?)?;
        // 77 coefficient digits and room for both signs, point, exponent marker and ten exponent digits.
        let mut bytes = Vec::with_capacity(91);
        write!(&mut bytes, "{decimal}").map_err(write_error)?;
        return settle(bytes, reservation);
    }
    let coefficient = coefficient(&buffer, parameters)?;
    let binary = super::super::binary::numeric_allocation_bound(coefficient, parameters.scale)?;
    let reservation = memory.reserve(arrow_step::numeric_bytes(binary).ok_or_else(size_error)?)?;
    settle(super::super::binary::numeric_write(coefficient, parameters.scale)?, reservation)
}

fn encode_json(cell: ArrowCell<'_>, ld: bool, memory: &Arc<MemoryBudget>) -> Result<Option<EncodedValue>> {
    let reservation = memory.reserve(structured_bound(cell)?)?;
    let mut bytes = Vec::new();
    let mut json = JsonWriter { ld, memory: None, float: &mut String::new() };
    json_cell(cell, &mut json, &mut bytes, 0)?;
    settle(bytes, reservation)
}

fn is_array_type(ty: PgType) -> bool {
    matches!(ty, PgType::Int4s | PgType::Int8s | PgType::Texts | PgType::Float4s | PgType::Float8s)
}

/// Whether the cell holds a list, which a PostgreSQL array can take. A set and a map are none.
fn is_list(cell: ArrowCell<'_>) -> bool {
    matches!(cell.sequence_kind(), Some(ListKind::List | ListKind::FixedSizeList(_)))
}

/// Encodes a list as an array of `ty`. `None` for a cell that holds none.
fn encode_sequence(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<EncodedValue>> {
    if !is_list(cell) {
        return Ok(None);
    }
    let Some((field, array, range)) = cell.sequence_range() else {
        return Ok(None);
    };
    if let Some(elements) = FlatElements::open(ty, field, array, range.clone()) {
        let reservation = memory.reserve(elements.bound()?)?;
        let mut bytes = Vec::new();
        if format == Format::Binary {
            bytes.try_reserve_exact(elements.binary_len()?).map_err(|_| size_error())?;
        }
        elements.write(format, &mut String::new(), &mut bytes)?;
        return settle(bytes, reservation);
    }
    let reservation = memory.reserve(array_bound(ty, cell, range.len())?)?;
    let bytes = array_payload(ty, format, range.len(), |writer| {
        for row in range {
            let cell = ArrowCell { field, array, row }.physical()?;
            if let Some(value) = typed_array_element(writer.element, cell)? {
                writer.push(|_| Ok(value))?;
            } else {
                writer.value(&read_leaf(cell)?)?;
            }
        }
        Ok(())
    })?;
    settle(bytes, reservation)
}

fn structured_bound(cell: ArrowCell<'_>) -> Result<usize> {
    rtdb_storage_encoding::byte_sum::ByteSum::of(cell.payload_bytes()?).times(32).plus(8192).bytes_or(size_error)
}

fn array_bound(ty: PgType, cell: ArrowCell<'_>, len: usize) -> Result<usize> {
    let floats = matches!(ty, PgType::Float4s | PgType::Float8s);
    arrow_step::array_bytes(cell.payload_bytes()?, len, floats).ok_or_else(size_error)
}

fn write_arrow_array(
    ty: PgType,
    format: Format,
    cell: ArrowCell<'_>,
    scratch: &mut CellScratch<'_>,
    output: &mut impl Write,
) -> Result<ArrowWrite> {
    if cell.is_null()? {
        return Ok(ArrowWrite::Null);
    }
    if !is_list(cell) {
        return Ok(ArrowWrite::Unsupported);
    }
    let Some((field, array, range)) = cell.sequence_range() else {
        return Ok(ArrowWrite::Unsupported);
    };
    if let Some(elements) = FlatElements::open(ty, field, array, range.clone()) {
        scratch.with_workspace(elements.bound()?, |float| elements.write(format, float, output))?;
        return Ok(ArrowWrite::Written);
    }
    let values = || range.clone().map(move |row| ArrowCell { field, array, row });
    let element = array_element_type(ty)?;
    let mut has_nulls = false;
    for value in values() {
        let Ok(Some(value)) = value.physical().and_then(|value| typed_array_element(element, value))
        else {
            return Ok(ArrowWrite::Unsupported);
        };
        has_nulls |= matches!(value, ArrayElement::Null);
    }
    scratch.with_workspace(array_bound(ty, cell, range.len())?, |float| {
        let mut writer = ArrayWriter::begin(ty, format, range.len(), has_nulls, float, output)?;
        for value in values() {
            writer.push(|element| typed_array_element(element, value.physical()?)?.ok_or_else(size_error))?;
        }
        writer.finish()
    })?;
    Ok(ArrowWrite::Written)
}

fn typed_array_element(element: PgType, cell: ArrowCell<'_>) -> Result<Option<ArrayElement<'_>>> {
    if cell.is_null()? {
        return Ok(Some(ArrayElement::Null));
    }
    if element == PgType::Text {
        return Ok(element_text(cell).map(ArrayElement::Text));
    }
    if !cell.field.metadata().is_empty() {
        return Ok(None);
    }
    let Some(values) = rtdb_columnar::Cells::open(cell.array)? else { return Ok(None); };
    Ok(values.get(cell.row)?.and_then(|raw| typed_numeric_element(element, raw)))
}

fn element_text(cell: ArrowCell<'_>) -> Option<&str> {
    if is_keyword_text(cell) { Some(cell.array.as_string::<i32>().value(cell.row)) } else { cell.utf8() }
}

fn settle(bytes: Vec<u8>, reservation: Arc<MemoryReservation>) -> Result<Option<EncodedValue>> {
    if !arrow_step::is_funded(bytes.capacity(), reservation.bytes()) {
        return Err(size_error());
    }
    Ok(Some(EncodedValue {
        bytes,
        _reservation: reservation,
    }))
}

fn read_leaf(cell: ArrowCell<'_>) -> Result<Value> {
    rtdb_columnar::read_value(cell.field, cell.array, cell.row)
}

/// Retained JSON has already paid for the whole cell.
/// A streaming writer admits validation of unrenderable leaves as it reaches them.
struct JsonWriter<'a> {
    ld: bool,
    memory: Option<&'a Arc<MemoryBudget>>,
    float: &'a mut String,
}

fn json_cell(
    cell: ArrowCell<'_>,
    json: &mut JsonWriter<'_>,
    output: &mut impl Write,
    depth: usize,
) -> Result<()> {
    if !arrow_step::admits_depth(depth) {
        return Err(size_error());
    }
    let cell = cell.physical()?;
    if cell.is_null()? {
        return write_bytes(output, b"null");
    }
    let ty = cell.field.data_type();
    if ty.is_string() && let Some(text) = cell.utf8() {
        return write_json(output, &text);
    }
    // Decimal annotations on other storage still have to be refused.
    if (ty.is_decimal() || matches!(ty, DataType::Dictionary(..)) || !cell.field.metadata().is_empty())
        && let Some((parameters, buffer)) = cell.decimal_coefficient()?
    {
        return json_decimal(parameters, buffer, json.ld, output);
    }
    if !ty.is_nested() {
        return json_leaf(cell, json, output);
    }
    if matches!(ty, DataType::Struct(_)) && let Some(children) = cell.structure() {
        return json_object(children, json, output, depth);
    }
    match cell.sequence_kind() {
        Some(ListKind::Map { .. }) => json_map(cell, json, output, depth),
        Some(kind @ (ListKind::List | ListKind::FixedSizeList(_) | ListKind::Set)) =>
            json_sequence(cell, kind == ListKind::Set, json, output, depth),
        _ => json_leaf(cell, json, output),
    }
}

fn json_decimal(
    parameters: DecimalParameters,
    buffer: [u8; 32],
    ld: bool,
    output: &mut impl Write,
) -> Result<()> {
    let decimal = decimal_display(parameters, buffer).ok_or_else(size_error)?;
    if ld {
        write!(output, r#"{{"@type":"xt:decimal","@value":"{decimal}"}}"#).map_err(write_error)
    } else {
        write!(output, "{decimal}").map_err(write_error)
    }
}

/// Writes the children that are not null, each under the name of its field.
fn json_object<'a>(
    children: impl Iterator<Item = ArrowCell<'a>>,
    json: &mut JsonWriter<'_>,
    output: &mut impl Write,
    depth: usize,
) -> Result<()> {
    write_bytes(output, b"{")?;
    let mut comma = false;
    for child in children {
        if child.is_null()? {
            continue;
        }
        if comma {
            write_bytes(output, b",")?;
        }
        comma = true;
        write_json(output, child.field.name())?;
        write_bytes(output, b":")?;
        json_cell(child, json, output, depth + 1)?;
    }
    write_bytes(output, b"}")
}

fn json_map(
    cell: ArrowCell<'_>,
    json: &mut JsonWriter<'_>,
    output: &mut impl Write,
    depth: usize,
) -> Result<()> {
    write_bytes(output, b"{")?;
    for (index, entry) in cell.sequence().ok_or_else(size_error)?.enumerate() {
        let (key, value) = map_entry(entry)?;
        if arrow_step::needs_comma(index) {
            write_bytes(output, b",")?;
        }
        json_map_key(key, output, json.memory)?;
        write_bytes(output, b":")?;
        json_cell(value, json, output, depth + 1)?;
    }
    write_bytes(output, b"}")
}

fn json_sequence(
    cell: ArrowCell<'_>,
    set: bool,
    json: &mut JsonWriter<'_>,
    output: &mut impl Write,
    depth: usize,
) -> Result<()> {
    let tagged = arrow_step::tags_set(json.ld, set);
    if tagged {
        write_bytes(output, b"{\"@type\":\"xt:set\",\"@value\":")?;
    }
    write_bytes(output, b"[")?;
    for (index, child) in cell.sequence().ok_or_else(size_error)?.enumerate() {
        if arrow_step::needs_comma(index) {
            write_bytes(output, b",")?;
        }
        json_cell(child, json, output, depth + 1)?;
    }
    write_bytes(output, if tagged { b"]}" } else { b"]" })
}

fn tagged(output: &mut impl Write, tag: &str, text: &(impl serde::Serialize + ?Sized)) -> Result<()> {
    write_bytes(output, b"{\"@type\":")?;
    write_json(output, &tag)?;
    write_bytes(output, b",\"@value\":")?;
    write_json(output, &text)?;
    write_bytes(output, b"}")
}

fn json_scalar_text(output: &mut impl Write, ld: bool, tag: &str, text: &(impl serde::Serialize + ?Sized)) -> Result<()> {
    if ld {
        tagged(output, tag, text)
    } else {
        write_json(output, &text)
    }
}

/// The extension that a field names, where it names one: `None` inside for a name that is not known.
fn extension_of(field: &arrow_schema::Field) -> Option<Option<rtdb_storage_encoding::extension::ExtensionType>> {
    field.extension_type_name().map(rtdb_storage_encoding::extension::ExtensionType::from_name)
}

fn json_leaf(
    cell: ArrowCell<'_>,
    json: &mut JsonWriter<'_>,
    output: &mut impl Write,
) -> Result<()> {
    if let Some(value) = json_integer(cell) {
        return write!(output, "{value}").map_err(write_error);
    }
    let ArrowCell { field, array, row } = cell;
    match (field.data_type(), extension_of(field)) {
        (DataType::Boolean, None) => write_bytes(output, boolean_text(array.as_boolean().value(row))),
        (DataType::Float32 | DataType::Float64, None) => json_float(cell, json.float, output),
        (DataType::Utf8, Some(Some(rtdb_storage_encoding::extension::ExtensionType::Keyword))) =>
            json_scalar_text(output, json.ld, "xt:keyword", array.as_string::<i32>().value(row)),
        (DataType::FixedSizeBinary(16), Some(Some(rtdb_storage_encoding::extension::ExtensionType::Uuid))) => json_uuid(cell, json.ld, output),
        _ => json_temporal(cell, json.ld, output, json.memory),
    }
}

fn boolean_text(value: bool) -> &'static [u8] {
    if value { b"true" } else { b"false" }
}

fn json_float(ArrowCell { array, row, .. }: ArrowCell<'_>, float: &mut String, output: &mut impl Write) -> Result<()> {
    let single = array.as_primitive_opt::<Float32Type>().map(|values| values.value(row));
    let value = single.map_or_else(|| array.as_primitive::<Float64Type>().value(row), f64::from);
    if !value.is_finite() {
        return Err(invalid("JSON cannot encode a non-finite number"));
    }
    super::write_float_cell(value, single, float, output)
}

fn json_uuid(cell: ArrowCell<'_>, ld: bool, output: &mut impl Write) -> Result<()> {
    let uuid = uuid::Uuid::from_slice(fixed_bytes(cell.array, cell.row, "Invalid result UUID array")?).map_err(invalid)?;
    json_scalar_text(output, ld, "xt:uuid", uuid.hyphenated().encode_lower(&mut uuid::Uuid::encode_buffer()))
}

/// Writes a time, a date or a duration, and refuses every other leaf.
fn json_temporal(
    cell: ArrowCell<'_>,
    ld: bool,
    output: &mut impl Write,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<()> {
    if let Some((tag, text)) = temporal_text(cell, TemporalTags::Json)? {
        let text = if arrow_step::drops_zone(ld, tag == "xt:timestamptz") {
            text.without_zone_name()
        } else {
            text
        };
        return json_scalar_text(output, ld, tag, &text);
    }
    validate_unrenderable_leaf(cell, memory)?;
    Err(json_representation_error())
}

fn json_map_key(
    key: ArrowCell<'_>,
    output: &mut impl Write,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<()> {
    let key = key.physical()?;
    if key.field.data_type().is_string() && let Some(text) = key.utf8() {
        return write_json(output, &text);
    }
    if key.is_null()? {
        return write_bytes(output, b"\"null\"");
    }
    if let Some(value) = json_integer(key) {
        return write!(output, "\"{value}\"").map_err(write_error);
    }
    json_leaf_key(key, output, memory)
}

/// Writes a key that is neither text, null nor an integer.
fn json_leaf_key(
    key: ArrowCell<'_>,
    output: &mut impl Write,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<()> {
    let ArrowCell { field, array, row } = key;
    match (field.data_type(), extension_of(field)) {
        (DataType::Boolean, None) => {
            write_bytes(output, b"\"")?;
            write_bytes(output, boolean_text(array.as_boolean().value(row)))?;
            write_bytes(output, b"\"")
        }
        (DataType::Utf8, Some(Some(rtdb_storage_encoding::extension::ExtensionType::Keyword))) => {
            write_json(output, &array.as_string::<i32>().value(row))
        }
        (DataType::FixedSizeBinary(16), Some(Some(rtdb_storage_encoding::extension::ExtensionType::Uuid))) => json_uuid(key, false, output),
        _ => {
            if let Some((_, text)) = temporal_text(key, TemporalTags::Json)? {
                return write_json(output, &text);
            }
            validate_unrenderable_leaf(key, memory)?;
            Err(json_representation_error())
        }
    }
}

fn validate_unrenderable_leaf(
    cell: ArrowCell<'_>,
    memory: Option<&Arc<MemoryBudget>>,
) -> Result<()> {
    if cell.field.extension_type_name() == Some(rtdb_storage_encoding::extension::ExtensionType::Uri.name()) {
        rtdb_storage_encoding::uri::UriParts::parse(cell.array.as_string::<i32>().value(cell.row))?;
        return Ok(());
    }
    let needs_layout_validation = match cell.sequence_kind() {
        Some(ListKind::TimestampTzRange) => range_bounds(cell)?.is_none(),
        Some(_) => true,
        None => cell.structure().is_some(),
    };
    if needs_layout_validation {
        let _scratch = memory
            .map(|memory| {
                memory.reserve(rtdb_columnar::estimate_read_value_bytes(
                    cell.field, cell.array, cell.row,
                )?)
            })
            .transpose()?;
        read_leaf(cell)?;
    }
    Ok(())
}

fn json_representation_error() -> Anomaly {
    Anomaly::from_code(
        JSON_ENCODE,
        "Value has no pinned JSON representation",
    )
}

fn map_entry(cell: ArrowCell<'_>) -> Result<(ArrowCell<'_>, ArrowCell<'_>)> {
    let mut fields = cell.structure().ok_or_else(size_error)?;
    let key = fields.next().ok_or_else(size_error)?;
    let value = fields.next().ok_or_else(size_error)?;
    Ok((key, value))
}

#[cfg(test)]
mod tests {
    use super::{
        ArrowCell, ArrowWrite, CellEncoder, CellScratch, Format, MemoryBudget, PgType, SessionEnvironment, Value, encode,
        encode_arrow, write_arrow_cell,
    };
    use crate::codec::encode_value;
    use rtdb_storage_encoding::{decimal_text::DecimalValue, id::{EntityId, Keyword}, ordered::StructFields};

    #[test]
    fn bytea_text_includes_the_prefix_up_to_the_last_pair_that_fits() {
        use super::arrow_step::hex_bytes;
        assert_eq!(hex_bytes(0), Some(2));
        assert_eq!(hex_bytes(usize::MAX / 2 - 1), Some(usize::MAX - 1));
        assert_eq!(hex_bytes(usize::MAX / 2), None);
        assert_eq!(hex_bytes(usize::MAX), None);
    }

    #[test]
    fn json_scalar_dispatch_preserves_signedness_and_refuses_stray_decimal_metadata() {
        use rtdb_storage_encoding::decimal_arrow::INTERNAL_DECIMAL_SCALE_KEY;
        let memory = MemoryBudget::new(0);
        let environment = SessionEnvironment::default();
        let mut scratch = CellScratch::new(&memory);
        let array = arrow_array::UInt64Array::from(vec![Some(u64::MAX), None]);
        let plain = arrow_schema::Field::new("x", arrow_schema::DataType::UInt64, true);
        let annotated = plain.clone().with_metadata([(INTERNAL_DECIMAL_SCALE_KEY, "128")]);
        for ty in [PgType::Json, PgType::JsonLd] {
            let mut out = Vec::new();
            let cell = ArrowCell { field: &plain, array: &array, row: 0 };
            let written = write_arrow_cell(ty, Format::Text, cell, &environment, &mut scratch, &mut out).unwrap();
            assert!(matches!(written, ArrowWrite::Written));
            assert_eq!(out, b"18446744073709551615");
            out.clear();
            super::json_map_key(cell, &mut out, None).unwrap();
            assert_eq!(out, br#""18446744073709551615""#);
            out.clear();
            let invalid = ArrowCell { field: &annotated, ..cell };
            let error = write_arrow_cell(ty, Format::Text, invalid, &environment, &mut scratch, &mut out).err().unwrap();
            assert_eq!(error.code, rtdb_value::errors::DECIMAL_METADATA);
            let null = ArrowCell { row: 1, ..invalid };
            let written = write_arrow_cell(ty, Format::Text, null, &environment, &mut scratch, &mut out).unwrap();
            assert!(matches!(written, ArrowWrite::Null));
            assert!(out.is_empty());
        }
    }

    #[test]
    fn temporal_rows_stream_into_exact_slices_and_plain_json_omits_only_the_name() {
        use rtdb_storage_encoding::logical::TimeUnit;
        let memory = MemoryBudget::new(1 << 20);
        let env = SessionEnvironment::default();
        let iso = SessionEnvironment::new([("datestyle", Some("iso8601"))].into_iter(), "UTC", &memory).unwrap();
        let held = memory.used_bytes();
        let value = Value::instant(-1, TimeUnit::Nanosecond, "UTC");
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("ts", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &[value]).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let mut scratch = CellScratch::new(&memory);
        for (ty, environment, expected) in [
            (PgType::TimestampTz, &env, "1969-12-31 23:59:59.999999+00:00"),
            (PgType::TimestampTz, &iso, "1969-12-31T23:59:59.999999999Z[UTC]"),
            (PgType::Json, &env, r#""1969-12-31T23:59:59.999999999Z""#),
            (PgType::JsonLd, &env, r#"{"@type":"xt:timestamptz","@value":"1969-12-31T23:59:59.999999999Z[UTC]"}"#),
        ] {
            let encoder = CellEncoder::new(ty, Format::Text, &logical, environment);
            let mut storage = [0; 96];
            let mut short = &mut storage[..expected.len() - 1];
            assert!(encoder.write_cell(cell, &mut scratch, &mut short).is_err());
            let mut exact = &mut storage[..expected.len()];
            assert!(encoder.write_cell(cell, &mut scratch, &mut exact).unwrap());
            assert!(exact.is_empty());
            assert_eq!(&storage[..expected.len()], expected.as_bytes());
            assert_eq!(memory.used_bytes(), held);
        }
    }

    #[test]
    fn array_and_nested_json_floats_share_one_buffer_across_rows() {
        let memory = MemoryBudget::new(1 << 20);
        let environment = SessionEnvironment::default();
        let mut scratch = CellScratch::new(&memory);
        scratch.float.reserve(64);
        let allocation = scratch.float.as_ptr();
        let numbers = Value::list(vec![Value::F64(f64::from_bits(1)), Value::Null, Value::F64(-0.0)]);
        let object = Value::Struct(StructFields::from([
            ("bool".into(), Value::Bool(true)),
            ("integer".into(), Value::U64(u64::MAX)),
            ("nested".into(), numbers.clone()),
        ]));
        for (ty, value, expected) in [
            (PgType::Float8s, numbers, "{4.9E-324,NULL,-0.0}"),
            (PgType::JsonLd, object, r#"{"bool":true,"integer":18446744073709551615,"nested":[4.9E-324,null,-0.0]}"#),
        ] {
            let logical = value.logical_type();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let field = rtdb_columnar::to_field("values", &logical).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let encoder = CellEncoder::new(ty, Format::Text, &logical, &environment);
            let mut out = Vec::new();
            scratch.float.clear();
            assert!(encoder.write_cell(cell, &mut scratch, &mut out).unwrap());
            assert_eq!(out.as_slice(), expected.as_bytes());
            assert_eq!(out, encode_value(ty, Format::Text, &value, &environment).unwrap());
            assert_eq!(scratch.float.as_ptr(), allocation);
            assert_eq!(scratch.float, "-0.0");
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn numeric_workspace_returns_the_charge_on_failure_and_rechecks_admission_on_reuse() {
        let memory = MemoryBudget::new(8192);
        let environment = SessionEnvironment::default();
        let value = Value::Decimal(DecimalValue::new(123i32.to_be_bytes().to_vec(), 8, 2, 32).unwrap());
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("amount", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &[value]).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let encoder = CellEncoder::new(PgType::Numeric, Format::Text, &logical, &environment);
        let mut scratch = CellScratch::new(&memory);
        let mut full: &mut [u8] = &mut [];
        assert!(encoder.write_cell(cell, &mut scratch, &mut full).is_err());
        assert_eq!(scratch.workspace.as_ref().unwrap().bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
        assert_eq!(memory.peak_bytes(), 8192);
        let held = memory.reserve(1).unwrap();
        let mut output = Vec::new();
        assert!(encoder.write_cell(cell, &mut scratch, &mut output).unwrap_err().is_memory_exhausted());
        assert!(output.is_empty());
        assert_eq!(memory.used_bytes(), 1);
        drop(held);
        assert!(encoder.write_cell(cell, &mut scratch, &mut output).unwrap());
        assert_eq!(output, b"1.23");
        assert_eq!(scratch.workspace.as_ref().unwrap().bytes(), 0);
        assert_eq!(memory.used_bytes(), 0);
    }

    #[test]
    fn signed_decimal_widths_and_scales_have_one_spelling_in_each_arrow_writer() {
        let memory = MemoryBudget::new(1 << 20);
        let environment = SessionEnvironment::default();
        for (width, coefficient, scale, text) in [
            (32u16, -123i128, 2, "-1.23"),
            (64, 0, 4, "0.0000"),
            (64, -1, -129, "-1E+129"),
            (128, 123, 129, "1.23E-127"),
            (128, 1, i32::MIN, "1E+2147483648"),
            (256, -7, i32::MAX, "-7E-2147483647"),
        ] {
            let bytes = arrow_buffer::i256::from_i128(coefficient).to_be_bytes();
            let unscaled = bytes[32 - usize::from(width / 8)..].to_vec();
            let value = Value::Decimal(DecimalValue::new(unscaled, 8, scale, width).unwrap());
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("amount", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, &[value]).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            let linked = format!(r#"{{"@type":"xt:decimal","@value":"{text}"}}"#);
            for (ty, expected) in [(PgType::Numeric, text), (PgType::Json, text), (PgType::JsonLd, linked.as_str())] {
                let mut out = Vec::new();
                let written = write_arrow_cell(ty, Format::Text, cell, &environment, &mut CellScratch::new(&memory), &mut out).unwrap();
                assert!(matches!(written, ArrowWrite::Written));
                assert_eq!(out.as_slice(), expected.as_bytes());
                let retained = encode_arrow(ty, Format::Text, &logical, cell, &environment, &memory).unwrap().unwrap();
                assert_eq!(retained.as_slice(), out.as_slice());
            }
            let mut transit = Vec::new();
            crate::codec::transit::write_arrow_json(&mut transit, cell).unwrap();
            assert_eq!(transit, format!(r#"["~#'","~f{text}"]"#).into_bytes());
            assert_eq!(memory.used_bytes(), 0);
        }
    }

    #[test]
    fn arrow_array_codecs_emit_the_reference_row_bytes() {
        let memory = MemoryBudget::new(1 << 20);
        let environment = SessionEnvironment::default();
        let cases = [
            (PgType::Int4s, Value::list(vec![Value::I32(i32::MIN), Value::I32(17)])),
            (PgType::Int8s, Value::list(vec![Value::I64(i64::MIN), Value::I64(i64::MAX)])),
            (PgType::Texts, Value::list(vec![
                Value::Utf8("hello,\"\\é".into()),
                Value::Utf8("NULL".into()),
                Value::Utf8(String::new()),
                Value::Null,
            ])),
            (PgType::Texts, Value::list(vec![
                Value::Keyword(Keyword::from_name("named/a\\\"é")),
                Value::Utf8("plain".into()),
                Value::Null,
            ])),
            (PgType::Float4s, Value::list(vec![
                Value::F32(-0.0),
                Value::Null,
                Value::F32(f32::from_bits(0x7fc0_1345)),
                Value::F32(f32::INFINITY),
            ])),
            (PgType::Float8s, Value::list(vec![
                Value::F32(0.2),
                Value::I64(i64::MAX),
                Value::F64(-0.0),
                Value::F64(f64::NEG_INFINITY),
                Value::Null,
            ])),
            (PgType::Float8s, Value::list(vec![])),
        ];
        for (ty, value) in cases {
            let logical = value.logical_type();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let field = rtdb_columnar::to_field("result", &logical).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            for format in [Format::Text, Format::Binary] {
                let expected = encode_value(ty, format, &value, &environment).unwrap();
                let mut bytes = Vec::new();
                assert!(matches!(
                    write_arrow_cell(ty, format, cell, &environment, &mut CellScratch::new(&memory), &mut bytes).unwrap(),
                    ArrowWrite::Written
                ));
                assert_eq!(bytes, expected, "{ty:?} {format:?}");
                if ty == PgType::Texts && format == Format::Text && expected.starts_with(b"{\"hello") {
                    assert_eq!(bytes.as_slice(), r#"{"hello,\"\\é","NULL","",NULL}"#.as_bytes());
                }
            }
        }
    }

    #[test]
    fn binary_arrow_arrays_preserve_element_lengths_and_float_bits() {
        let value = Value::FixedSizeList(vec![Value::F32(f32::from_bits(0x7fa0_0001)), Value::Null].into());
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &[value]).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let mut output = Vec::new();
        let written = write_arrow_cell(
            PgType::Float4s, Format::Binary, cell, &SessionEnvironment::default(),
            &mut CellScratch::new(&MemoryBudget::new(1 << 20)), &mut output,
        ).unwrap();
        assert!(matches!(written, ArrowWrite::Written));
        let words = [1i32, 1, 700, 2, 1, 4, 0x7fa0_0001, -1];
        assert_eq!(output, words.into_iter().flat_map(i32::to_be_bytes).collect::<Vec<_>>());
    }

    #[test]
    fn arrow_integer_array_admission_precedes_nullable_binary_output() {
        let value = Value::list(vec![Value::I64(-1), Value::Null]);
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let environment = SessionEnvironment::default();
        let mut output = Vec::new();
        let error = write_arrow_cell(
            PgType::Int8s, Format::Binary, cell, &environment, &mut CellScratch::new(&MemoryBudget::new(0)), &mut output,
        ).err().unwrap();
        assert_eq!(error.code.name, "rtdb/memory-budget-exceeded");
        assert!(output.is_empty());

        write_arrow_cell(
            PgType::Int8s, Format::Binary, cell, &environment, &mut CellScratch::new(&MemoryBudget::new(1 << 20)), &mut output,
        ).unwrap();
        assert_eq!(output, encode_value(PgType::Int8s, Format::Binary, &value, &environment).unwrap());
    }

    #[test]
    fn arrow_array_with_incompatible_element_declines_before_writing() {
        let value = Value::list(vec![
            Value::Utf8("plain".into()),
            Value::I32(17),
        ]);
        let logical = value.logical_type();
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
        let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        for format in [Format::Text, Format::Binary] {
            let mut output = b"previous cell".to_vec();
            let written = write_arrow_cell(PgType::Texts, format, cell, &environment, &mut CellScratch::new(&memory), &mut output).unwrap();
            assert!(matches!(written, ArrowWrite::Unsupported));
            assert_eq!(output.as_slice(), b"previous cell");
            let actual = encode_arrow(PgType::Texts, format, &logical, cell, &environment, &memory).err().unwrap();
            let expected = encode_value(PgType::Texts, format, &value, &environment).unwrap_err();
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn arrow_keyword_and_unsigned_cells_keep_wire_bytes_and_integer_width_errors() {
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        let cases = [
            (PgType::Keyword, Value::Keyword(Keyword::from_name("topic/été"))),
            (PgType::Int2, Value::U16(i16::MAX as u16)),
            (PgType::Int4, Value::U32(i32::MAX as u32)),
            (PgType::Int8, Value::U64(u64::MAX)),
        ];
        for (ty, value) in cases {
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("result", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let cell = ArrowCell { field: &field, array: array.as_ref(), row: 0 };
            for format in [Format::Text, Format::Binary] {
                let mut output = Vec::new();
                let actual = write_arrow_cell(ty, format, cell, &environment, &mut CellScratch::new(&memory), &mut output);
                match encode_value(ty, format, &value, &environment) {
                    Ok(expected) => {
                        assert!(matches!(actual.unwrap(), ArrowWrite::Written));
                        assert_eq!(output, expected);
                    }
                    Err(error) => {
                        assert_eq!(actual.err().unwrap(), error);
                        assert!(output.is_empty());
                    }
                }
            }
        }
    }

    #[test]
    fn arrow_integer_and_keyword_cells_use_the_reached_union_leg() {
        let values = [Value::I32(-17), Value::Keyword(Keyword::from_name("active/key")), Value::U32(40)];
        let logical = rtdb_storage_encoding::logical::LogicalType::from_legs(values.iter().map(Value::logical_type));
        let field = rtdb_columnar::to_field("result", &logical).unwrap();
        let array = rtdb_columnar::copy_array(&logical, &values).unwrap();
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 20);
        for (row, (ty, expected)) in [
            (PgType::Int4, (-17i32).to_be_bytes().as_slice()),
            (PgType::Keyword, b"active/key"),
            (PgType::Int4, 40i32.to_be_bytes().as_slice()),
        ].into_iter().enumerate() {
            let cell = ArrowCell { field: &field, array: array.as_ref(), row };
            let mut output = Vec::new();
            let written = write_arrow_cell(ty, Format::Binary, cell, &environment, &mut CellScratch::new(&memory), &mut output).unwrap();
            assert!(matches!(written, ArrowWrite::Written));
            assert_eq!(output, expected);
        }
    }

    #[test]
    fn arrow_json_list_does_not_reserve_row_decoder_scratch_per_item() {
        let values = Value::list(vec![Value::I64(0); 20_000]);
        let logical = values.logical_type();
        let array = rtdb_columnar::copy_array(&logical, &[values]).unwrap();
        let field = rtdb_columnar::to_field("values", &logical).unwrap();
        let cell = ArrowCell {
            array: array.as_ref(),
            field: &field,
            row: 0,
        };
        let memory = MemoryBudget::new(48 << 20);
        let wire = encode_arrow(
            PgType::Json,
            Format::Text,
            &logical,
            cell,
            &SessionEnvironment::default(),
            &memory,
        )
        .unwrap()
        .unwrap();
        assert_eq!(wire.as_slice().len(), 40_001);
    }

    #[test]
    fn structured_arrow_output_matches_postgres_wire_encodings() {
        let decimal = |coefficient: i128, scale| {
            Value::Decimal(
                DecimalValue::new(coefficient.to_be_bytes().to_vec(), 20, scale, 128).unwrap(),
            )
        };
        let record = Value::Struct(StructFields::from([
            (
                "id".into(),
                EntityId::uuid("6ebd7d7e-1f4b-4332-a36e-6048a03e38ed")
                    .unwrap()
                    .as_value(),
            ),
            (
                "nested".into(),
                Value::list(vec![
                    Value::Struct(StructFields::from([
                        ("null".into(), Value::Null),
                        ("number".into(), decimal(-123, 129)),
                    ])),
                    Value::Null,
                ]),
            ),
            (
                "set".into(),
                Value::Set(vec![Value::Utf8("escape \"\\".into()), Value::I64(-17)]),
            ),
            (
                "map".into(),
                Value::Map {
                    sorted: false,
                    entries: vec![(Value::Utf8("kept".into()), Value::Null)],
                },
            ),
        ]));
        let cases = [
            (PgType::Json, record.clone()),
            (PgType::JsonLd, record),
            (PgType::Numeric, decimal(-123, 129)),
            (PgType::Numeric, decimal(3, -130)),
        ];
        let environment = SessionEnvironment::default();
        let memory = MemoryBudget::new(1 << 24);
        for (ty, value) in cases {
            let logical = value.logical_type();
            let field = rtdb_columnar::to_field("out", &logical).unwrap();
            let array = rtdb_columnar::copy_array(&logical, std::slice::from_ref(&value)).unwrap();
            let cell = ArrowCell {
                field: &field,
                array: array.as_ref(),
                row: 0,
            };
            for format in [Format::Text, Format::Binary] {
                let expected = encode(ty, format, &value, &environment, &memory)
                    .unwrap()
                    .unwrap();
                let encoded = encode_arrow(ty, format, &logical, cell, &environment, &memory)
                    .unwrap()
                    .unwrap();
                assert_eq!(encoded.as_slice(), expected.as_slice(), "{ty:?} {format:?}");
            }
        }
    }
}
