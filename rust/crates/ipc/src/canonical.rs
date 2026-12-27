//! Canonical RTDB Arrow V5 IPC encoder for streams, files, and fixed-size patched pages.
//!
//! Writes Arrow V5 messages directly with 8-byte alignment, exact field null counts, validity
//! bitmaps present only when nulls occur or an erase may add some ([`super::patch_room`]), zeroed bitmap tail bits, full-width signed decimal
//! parameters, deterministic metadata key order, and standard 8-byte end-of-stream markers.

use std::borrow::Borrow;
use std::io::{self, Write};
use std::sync::Arc;

use arrow_array::{
    Array, OffsetSizeTrait, RecordBatch,
    types::{Int16Type, Int32Type, Int64Type, RunEndIndexType},
};
use arrow_buffer::{ArrowNativeType, BooleanBuffer, Buffer};
use arrow_data::{ArrayData, BufferSpec};
use rtdb_arrow_ipc::MessageHeader;
use arrow_schema::{ArrowError, DataType, Field, IntervalUnit, Schema, TimeUnit, UnionMode};
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, UnionWIPOffset, Vector, WIPOffset};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{run_ends_within, runs_of_rows};
use rtdb_value::decimal_arrow::{
    INTERNAL_DECIMAL_PRECISION_KEY, INTERNAL_DECIMAL_SCALE_KEY, decimal_field_parameters,
};
use rtdb_value::error::{Anomaly, Result};
use rtdb_value::extension::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY};

use super::{buffer_of, canonical_step, child_of, column_shape::ColumnShape, invalid, patch_room::stores_bitmap, slice_rules::{cleaned_last_byte, moved_offset}, zeros};

const VERSION: i16 = rtdb_arrow_ipc::MetadataVersion::V5.0;
/// The columns that a stored page can lose values of after it was written. Their validity bitmaps are written even where no
/// value is null, so that a patched page keeps the layout of the one that it replaces.
pub const PATCHED_COLUMNS: [&str; 2] = ["_write_admission", "_delete_units"];
pub const FILE_MAGIC: &[u8; 6] = b"ARROW1";
pub use rtdb_columnar::ipc::framing::END_OF_STREAM as EOS_MARKER;
use rtdb_columnar::ipc::{framing::MessagePrefix, message_frame::placed_buffer, message_place::refilled_metadata};

/// Whether every field of `schema` is encoded directly by the canonical RTDB IPC encoder.
pub fn supports(schema: &Schema) -> bool {
    schema.fields().iter().all(|field| supports_data_type(field.data_type()))
}

fn supports_primitive_type(value: &DataType) -> bool {
    matches!(
        value,
        DataType::Null
            | DataType::Boolean
            | DataType::Int8 | DataType::Int16 | DataType::Int32 | DataType::Int64
            | DataType::UInt8 | DataType::UInt16 | DataType::UInt32 | DataType::UInt64
            | DataType::Float16 | DataType::Float32 | DataType::Float64
            | DataType::Utf8 | DataType::LargeUtf8 | DataType::Binary | DataType::LargeBinary
            | DataType::FixedSizeBinary(_)
            | DataType::Date32 | DataType::Date64 | DataType::Time32(_) | DataType::Time64(_)
            | DataType::Timestamp(..) | DataType::Duration(_) | DataType::Interval(_)
            | DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..)
    )
}

fn supports_data_type(value: &DataType) -> bool {
    if supports_primitive_type(value) { return true; }
    supports_nested_type(value)
}

fn supports_nested_type(value: &DataType) -> bool {
    match value {
        DataType::List(child) | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _) | DataType::Map(child, _) => supports_data_type(child.data_type()),
        DataType::Struct(fields) => fields.iter().all(|child| supports_data_type(child.data_type())),
        DataType::Union(fields, _) => fields.iter().all(|(_, child)| supports_data_type(child.data_type())),
        DataType::RunEndEncoded(ends, values) => supports_run_end_type(ends, values),
        _ => false,
    }
}

fn supports_run_end_type(ends: &Field, values: &Field) -> bool {
    matches!(ends.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64)
        && supports_data_type(values.data_type())
}

/// Writes the schema, each page, and the Arrow V5 end-of-stream marker to `sink`.
/// A page whose schema differs from `schema` is rejected before any of its bytes are written.
pub fn write_stream<'a, W: Write>(
    schema: &Schema,
    pages: impl IntoIterator<Item = &'a RecordBatch>,
    memory: &Arc<MemoryBudget>,
    sink: W,
) -> Result<W> {
    write_pages(schema, pages.into_iter().map(Ok), memory, sink)
}

pub fn write_pages<W: Write, P: Borrow<RecordBatch>>(
    schema: &Schema,
    pages: impl IntoIterator<Item = Result<P>>,
    memory: &Arc<MemoryBudget>,
    mut sink: W,
) -> Result<W> {
    let metadata = schema_message(schema)?;
    frame(&mut sink, &metadata, true).map_err(io_error)?;
    let mut body = Body::default();
    for page in pages {
        let page = page?;
        let page: &RecordBatch = page.borrow();
        if page.schema_ref().as_ref() != schema {
            return Err(Anomaly::from_code(crate::errors::ARROW_SCHEMA, "Arrow page schema differs from its declared stream schema"));
        }
        body.page(schema, page, memory)?;
        let metadata = body.message(page.num_rows())?;
        frame(&mut sink, &metadata, true).map_err(io_error)?;
        body.write(&mut sink).map_err(io_error)?;
        body.clear();
    }
    sink.write_all(&EOS_MARKER).map_err(invalid)?;
    sink.flush().map_err(invalid)?;
    Ok(sink)
}

/// Incremental canonical Arrow V5 file writer: magic padded to eight bytes, schema and batch
/// frames, end-of-stream marker, footer, footer length, and trailing magic.
pub struct FileWriter<W> {
    sink: W,
    schema: Schema,
    position: u64,
    blocks: Vec<rtdb_arrow_ipc::Block>,
    body: Body,
}

impl<W: Write> FileWriter<W> {
    pub fn new(mut sink: W, schema: &Schema) -> Result<Self> {
        let metadata = schema_message(schema)?;
        sink.write_all(FILE_MAGIC).map_err(invalid)?;
        sink.write_all(&[0; 2]).map_err(invalid)?;
        let framed = frame(&mut sink, &metadata, true).map_err(io_error)?;
        let position = canonical_step::initial_file_position(u64::try_from(framed).map_err(invalid)?)
            .ok_or_else(|| invalid("Arrow file length exceeds the format"))?;
        Ok(Self {
            sink,
            schema: schema.clone(),
            position,
            blocks: Vec::new(),
            body: Body::default(),
        })
    }

    pub fn validate_batch(&self, page: &RecordBatch) -> Result<()> {
        if page.schema_ref().as_ref() != &self.schema {
            return Err(Anomaly::from_code(crate::errors::ARROW_SCHEMA, "Arrow page schema differs from its declared stream schema"));
        }
        Ok(())
    }

    /// Writes one page whose schema matches this file's schema.
    pub fn write_batch(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (metadata_length, body_length) =
            write_record_batch(&self.schema, &mut self.body, page, memory, &mut self.sink)?;
        self.record_block(metadata_length, body_length)
    }

    pub fn write_prepared(
        &mut self,
        schema: &Schema,
        frame: &[u8],
        metadata_length: i32,
        body_length: i64,
    ) -> Result<()> {
        if schema != &self.schema {
            return Err(Anomaly::from_code(crate::errors::ARROW_SCHEMA, "Prepared Arrow page schema differs from its file schema"));
        }
        self.sink.write_all(frame).map_err(io_error)?;
        self.record_block(metadata_length, body_length)
    }

    fn record_block(&mut self, metadata_length: i32, body_length: i64) -> Result<()> {
        let offset = i64::try_from(self.position).map_err(invalid)?;
        let meta_u64 = u64::try_from(metadata_length).map_err(invalid)?;
        let body_u64 = u64::try_from(body_length).map_err(invalid)?;
        self.position = canonical_step::next_file_position(self.position, meta_u64, body_u64)
            .ok_or_else(|| invalid("Arrow file length exceeds the format"))?;
        self.blocks.push(rtdb_arrow_ipc::Block::new(offset, metadata_length, body_length));
        Ok(())
    }

    pub fn position(&self) -> u64 {
        self.position
    }

    pub fn sink(&mut self) -> &mut W {
        &mut self.sink
    }

    pub fn finish(mut self) -> Result<W> {
        self.sink.write_all(&EOS_MARKER).map_err(invalid)?;
        let footer = file_footer(&self.schema, &self.blocks)?;
        self.sink.write_all(&footer).map_err(invalid)?;
        self.sink
            .write_all(&i32::try_from(footer.len()).map_err(invalid)?.to_le_bytes())
            .map_err(invalid)?;
        self.sink.write_all(FILE_MAGIC).map_err(invalid)?;
        self.sink.flush().map_err(invalid)?;
        Ok(self.sink)
    }
}

pub fn encode_record_batch(
    schema: &Schema,
    page: &RecordBatch,
    memory: &Arc<MemoryBudget>,
    mut sink: impl Write,
) -> Result<(i32, i64)> {
    write_record_batch(schema, &mut Body::default(), page, memory, &mut sink)
}

/// `page` as one block of exactly `metadata_length` framed metadata bytes and `body_length` body
/// bytes, each padded with zeros and the message declaring the padded body, so it stands in for a
/// block of those lengths.
pub fn encode_padded_record_batch(
    schema: &Schema, page: &RecordBatch, metadata_length: i32, body_length: i64, memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    let mut body = Body::default();
    body.page(schema, page, memory)?;
    let metadata = body.message_of_length(page.num_rows(), body_length)?;
    let (metadata_end, body_end) = (
        usize::try_from(metadata_length).map_err(invalid)?,
        usize::try_from(body_length).map_err(invalid)?,
    );
    let outgrown = || Anomaly::from_code(crate::errors::PATCHED_PAGE_OUTGROWN, "A patched page does not fit the block it replaces");
    let stated = refilled_metadata(metadata.len(), metadata_length).ok_or_else(outgrown)?;
    if !canonical_step::padded_body_fits(body.length, body_length) { return Err(outgrown()); }
    let capacity = canonical_step::padded_block_capacity(metadata_end, body_end).ok_or_else(outgrown)?;
    let mut block = Vec::with_capacity(capacity);
    block.extend_from_slice(MessagePrefix::new(true, stated).bytes());
    block.extend_from_slice(&metadata);
    block.resize(metadata_end, 0);
    body.write(&mut block).map_err(io_error)?;
    block.resize(metadata_end + body_end, 0);
    Ok(block)
}

fn write_record_batch(
    schema: &Schema,
    body: &mut Body,
    page: &RecordBatch,
    memory: &Arc<MemoryBudget>,
    sink: &mut impl Write,
) -> Result<(i32, i64)> {
    body.clear();
    body.page(schema, page, memory)?;
    let metadata = body.message(page.num_rows())?;
    let framed = frame(sink, &metadata, true).map_err(io_error)?;
    body.write(sink).map_err(io_error)?;
    Ok((i32::try_from(framed).map_err(invalid)?, body.length))
}

fn io_error(error: io::Error) -> Anomaly {
    invalid(ArrowError::from(error))
}

/// Frames a FlatBuffer IPC message so the prefix and metadata end on an 8-byte boundary.
/// Returns the total number of framed bytes written.
pub fn frame(out: &mut impl Write, metadata: &[u8], continuation: bool) -> io::Result<usize> {
    let (prefix, padding) = MessagePrefix::padded(metadata.len(), continuation, 8)?;
    out.write_all(prefix.bytes())?;
    out.write_all(metadata)?;
    out.write_all(zeros(padding))?;
    canonical_step::framed_total_bytes(prefix.bytes().len(), metadata.len(), padding)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Arrow frame length overflow"))
}

pub fn message(
    mut builder: FlatBufferBuilder<'_>,
    version: i16,
    header_type: MessageHeader,
    header: WIPOffset<UnionWIPOffset>,
    body: i64,
) -> Vec<u8> {
    let mut table = rtdb_arrow_ipc::MessageBuilder::new(&mut builder);
    table.add_version(rtdb_arrow_ipc::MetadataVersion(version));
    table.add_header_type(header_type);
    table.add_bodyLength(body);
    table.add_header(header);
    let root = table.finish();
    builder.finish(root, None);
    builder.finished_data().to_vec()
}

fn write_with_last_byte(out: &mut impl Write, bitmap: &[u8], last: u8) -> io::Result<()> {
    let Some((_, prefix)) = bitmap.split_last() else { return Ok(()) };
    out.write_all(prefix)?;
    out.write_all(&[last])
}

/// Canonical schema message for `schema`, decimal parameters at their full signed width.
pub fn schema_message(schema: &Schema) -> Result<Vec<u8>> {
    validate_schema(schema)?;
    let mut builder = FlatBufferBuilder::new();
    let header = encode_schema(&mut builder, schema)?;
    Ok(message(builder, VERSION, MessageHeader::Schema, header.as_union_value(), 0))
}

fn validate_schema(schema: &Schema) -> Result<()> {
    fn validate(field: &Field) -> Result<()> {
        for child in children(field.data_type()) {
            validate(child)?;
        }
        decimal_field_parameters(field).map(drop)
    }
    if schema.metadata().keys().any(|key| reserved(key)) {
        return Err(Anomaly::from_code(crate::errors::DECIMAL_METADATA, "Decimal annotation belongs to a field"));
    }
    for field in schema.fields() {
        validate(field)?;
    }
    Ok(())
}

fn encode_schema<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    schema: &Schema,
) -> Result<WIPOffset<rtdb_arrow_ipc::Schema<'b>>> {
    let fields = schema
        .fields()
        .iter()
        .map(|field| encode_field(builder, field))
        .collect::<Result<Vec<_>>>()?;
    let fields = builder.create_vector(&fields);
    let metadata = key_values(builder, schema.metadata(), false);
    let mut table = rtdb_arrow_ipc::SchemaBuilder::new(builder);
    table.add_endianness(rtdb_arrow_ipc::Endianness::Little);
    table.add_fields(fields);
    table.add_custom_metadata(metadata);
    Ok(table.finish())
}

fn file_footer(schema: &Schema, blocks: &[rtdb_arrow_ipc::Block]) -> Result<Vec<u8>> {
    let mut builder = FlatBufferBuilder::new();
    let schema = encode_schema(&mut builder, schema)?;
    let dictionaries = builder.create_vector::<rtdb_arrow_ipc::Block>(&[]);
    let batches = builder.create_vector(blocks);
    let mut table = rtdb_arrow_ipc::FooterBuilder::new(&mut builder);
    table.add_schema(schema);
    table.add_dictionaries(dictionaries);
    table.add_recordBatches(batches);
    table.add_version(rtdb_arrow_ipc::MetadataVersion::V5);
    let root = table.finish();
    builder.finish(root, None);
    Ok(builder.finished_data().to_vec())
}

fn reserved(key: &str) -> bool {
    matches!(key, INTERNAL_DECIMAL_PRECISION_KEY | INTERNAL_DECIMAL_SCALE_KEY)
}

fn children(data_type: &DataType) -> Vec<&Field> {
    match data_type {
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => vec![child.as_ref()],
        DataType::Struct(fields) => fields.iter().map(|child| child.as_ref()).collect(),
        DataType::Union(fields, _) => fields.iter().map(|(_, child)| child.as_ref()).collect(),
        DataType::RunEndEncoded(ends, values) => vec![ends.as_ref(), values.as_ref()],
        DataType::ListView(child) | DataType::LargeListView(child) => vec![child.as_ref()],
        _ => Vec::new(),
    }
}

#[allow(clippy::disallowed_types, reason = "Arrow's metadata type; the pairs are sorted before they are written")]
fn key_values<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    metadata: &std::collections::HashMap<String, String>,
    field: bool,
) -> WIPOffset<Vector<'b, ForwardsUOffset<rtdb_arrow_ipc::KeyValue<'b>>>> {
    fn rank(key: &str) -> (u8, &str) {
        let group = canonical_step::metadata_key_group(key == EXTENSION_NAME_KEY, key == EXTENSION_METADATA_KEY);
        (group, key)
    }
    let mut values: Vec<(&String, &String)> = metadata.iter()
        .filter(|(key, _)| canonical_step::include_metadata_entry(field, reserved(key.as_str())))
        .collect();
    values.sort_by(|left, right| rank(left.0.as_str()).cmp(&rank(right.0.as_str())));
    let entries: Vec<_> = values
        .into_iter()
        .map(|(key, value)| {
            let key = builder.create_string(key);
            let value = builder.create_string(value);
            let mut table = rtdb_arrow_ipc::KeyValueBuilder::new(builder);
            table.add_key(key);
            table.add_value(value);
            table.finish()
        })
        .collect();
    builder.create_vector(&entries)
}

fn encode_field<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    field: &Field,
) -> Result<WIPOffset<rtdb_arrow_ipc::Field<'b>>> {
    let name = builder.create_string(field.name());
    let (type_type, ty) = encode_type(builder, field)?;
    let children = children(field.data_type())
        .into_iter()
        .map(|child| encode_field(builder, child))
        .collect::<Result<Vec<_>>>()?;
    let children = builder.create_vector(&children);
    let metadata = key_values(builder, field.metadata(), true);
    let mut table = rtdb_arrow_ipc::FieldBuilder::new(builder);
    table.add_name(name);
    table.add_nullable(field.is_nullable());
    table.add_type_type(type_type);
    table.add_type_(ty);
    table.add_children(children);
    table.add_custom_metadata(metadata);
    Ok(table.finish())
}

fn ipc_time_unit(unit: &TimeUnit) -> rtdb_arrow_ipc::TimeUnit {
    match unit {
        TimeUnit::Second => rtdb_arrow_ipc::TimeUnit::SECOND,
        TimeUnit::Millisecond => rtdb_arrow_ipc::TimeUnit::MILLISECOND,
        TimeUnit::Microsecond => rtdb_arrow_ipc::TimeUnit::MICROSECOND,
        TimeUnit::Nanosecond => rtdb_arrow_ipc::TimeUnit::NANOSECOND,
    }
}

fn encode_int_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    width: i32,
    signed: bool,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let mut t = rtdb_arrow_ipc::IntBuilder::new(builder);
    t.add_bitWidth(width);
    t.add_is_signed(signed);
    (rtdb_arrow_ipc::Type::Int, t.finish().as_union_value())
}

fn encode_float_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    precision: rtdb_arrow_ipc::Precision,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let mut t = rtdb_arrow_ipc::FloatingPointBuilder::new(builder);
    t.add_precision(precision);
    (rtdb_arrow_ipc::Type::FloatingPoint, t.finish().as_union_value())
}

fn int_type_spec(data_type: &DataType) -> Option<(i32, bool)> {
    match data_type {
        DataType::Int8 => Some((8, true)),
        DataType::Int16 => Some((16, true)),
        DataType::Int32 => Some((32, true)),
        DataType::Int64 => Some((64, true)),
        _ => unsigned_int_type_spec(data_type),
    }
}

fn unsigned_int_type_spec(data_type: &DataType) -> Option<(i32, bool)> {
    match data_type {
        DataType::UInt8 => Some((8, false)),
        DataType::UInt16 => Some((16, false)),
        DataType::UInt32 => Some((32, false)),
        DataType::UInt64 => Some((64, false)),
        _ => None,
    }
}

fn encode_numeric_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    data_type: &DataType,
) -> Option<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    if let Some((w, s)) = int_type_spec(data_type) { return Some(encode_int_type(builder, w, s)); }
    match data_type {
        DataType::Float16 => Some(encode_float_type(builder, rtdb_arrow_ipc::Precision::HALF)),
        DataType::Float32 => Some(encode_float_type(builder, rtdb_arrow_ipc::Precision::SINGLE)),
        DataType::Float64 => Some(encode_float_type(builder, rtdb_arrow_ipc::Precision::DOUBLE)),
        _ => None,
    }
}

fn encode_simple_or_binary_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    data_type: &DataType,
) -> Option<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    use rtdb_arrow_ipc::Type;
    Some(match data_type {
        DataType::Null => (Type::Null, rtdb_arrow_ipc::NullBuilder::new(builder).finish().as_union_value()),
        DataType::Boolean => (Type::Bool, rtdb_arrow_ipc::BoolBuilder::new(builder).finish().as_union_value()),
        DataType::Utf8 => (Type::Utf8, rtdb_arrow_ipc::Utf8Builder::new(builder).finish().as_union_value()),
        DataType::LargeUtf8 => (Type::LargeUtf8, rtdb_arrow_ipc::LargeUtf8Builder::new(builder).finish().as_union_value()),
        DataType::Binary => (Type::Binary, rtdb_arrow_ipc::BinaryBuilder::new(builder).finish().as_union_value()),
        DataType::LargeBinary => (Type::LargeBinary, rtdb_arrow_ipc::LargeBinaryBuilder::new(builder).finish().as_union_value()),
        DataType::FixedSizeBinary(width) => {
            let mut t = rtdb_arrow_ipc::FixedSizeBinaryBuilder::new(builder);
            t.add_byteWidth(*width);
            (Type::FixedSizeBinary, t.finish().as_union_value())
        }
        _ => return None,
    })
}

fn encode_date_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    is_day: bool,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let unit = if is_day { rtdb_arrow_ipc::DateUnit::DAY } else { rtdb_arrow_ipc::DateUnit::MILLISECOND };
    let mut t = rtdb_arrow_ipc::DateBuilder::new(builder);
    t.add_unit(unit);
    (rtdb_arrow_ipc::Type::Date, t.finish().as_union_value())
}

fn encode_time_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    time: &TimeUnit,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let width = canonical_step::time_bit_width(matches!(time, TimeUnit::Second | TimeUnit::Millisecond));
    let mut t = rtdb_arrow_ipc::TimeBuilder::new(builder);
    t.add_unit(ipc_time_unit(time));
    t.add_bitWidth(width);
    (rtdb_arrow_ipc::Type::Time, t.finish().as_union_value())
}

fn encode_temporal_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    data_type: &DataType,
) -> Option<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    Some(match data_type {
        DataType::Date32 => encode_date_type(builder, true),
        DataType::Date64 => encode_date_type(builder, false),
        DataType::Time32(time) | DataType::Time64(time) => encode_time_type(builder, time),
        DataType::Timestamp(time, zone) => encode_timestamp_type(builder, time, zone.as_deref()),
        DataType::Duration(time) => {
            let mut t = rtdb_arrow_ipc::DurationBuilder::new(builder);
            t.add_unit(ipc_time_unit(time));
            (rtdb_arrow_ipc::Type::Duration, t.finish().as_union_value())
        }
        DataType::Interval(interval) => encode_interval_type(builder, interval),
        _ => return None,
    })
}

fn encode_timestamp_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    time: &TimeUnit,
    zone: Option<&str>,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let zone = zone.filter(|z| !z.is_empty()).map(|z| builder.create_string(z));
    let mut t = rtdb_arrow_ipc::TimestampBuilder::new(builder);
    t.add_unit(ipc_time_unit(time));
    if let Some(zone) = zone { t.add_timezone(zone); }
    (rtdb_arrow_ipc::Type::Timestamp, t.finish().as_union_value())
}

fn encode_interval_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    interval: &IntervalUnit,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let unit = match interval {
        IntervalUnit::YearMonth => rtdb_arrow_ipc::IntervalUnit::YEAR_MONTH,
        IntervalUnit::DayTime => rtdb_arrow_ipc::IntervalUnit::DAY_TIME,
        IntervalUnit::MonthDayNano => rtdb_arrow_ipc::IntervalUnit::MONTH_DAY_NANO,
    };
    let mut t = rtdb_arrow_ipc::IntervalBuilder::new(builder);
    t.add_unit(unit);
    (rtdb_arrow_ipc::Type::Interval, t.finish().as_union_value())
}

fn encode_decimal_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    field: &Field,
) -> Result<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    let parameters = decimal_field_parameters(field)?
        .ok_or_else(|| invalid("Arrow decimal field has no parameters"))?;
    let mut t = rtdb_arrow_ipc::DecimalBuilder::new(builder);
    t.add_precision(parameters.precision);
    t.add_scale(parameters.scale);
    t.add_bitWidth(i32::from(parameters.bit_width));
    Ok((rtdb_arrow_ipc::Type::Decimal, t.finish().as_union_value()))
}

fn encode_union_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    fields: &arrow_schema::UnionFields,
    mode: &UnionMode,
) -> (rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>) {
    let ids: Vec<i32> = fields.iter().map(|(id, _)| i32::from(id)).collect();
    let identity = ids.iter().enumerate().all(|(index, id)| usize::try_from(*id) == Ok(index));
    let ids = (!identity).then(|| builder.create_vector(&ids));
    let mut t = rtdb_arrow_ipc::UnionBuilder::new(builder);
    t.add_mode(match mode {
        UnionMode::Sparse => rtdb_arrow_ipc::UnionMode::Sparse,
        UnionMode::Dense => rtdb_arrow_ipc::UnionMode::Dense,
    });
    if let Some(ids) = ids { t.add_typeIds(ids); }
    (rtdb_arrow_ipc::Type::Union, t.finish().as_union_value())
}

fn encode_list_or_map_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    data_type: &DataType,
) -> Option<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    use rtdb_arrow_ipc::Type;
    Some(match data_type {
        DataType::List(_) => (Type::List, rtdb_arrow_ipc::ListBuilder::new(builder).finish().as_union_value()),
        DataType::LargeList(_) => (Type::LargeList, rtdb_arrow_ipc::LargeListBuilder::new(builder).finish().as_union_value()),
        DataType::FixedSizeList(_, size) => {
            let mut t = rtdb_arrow_ipc::FixedSizeListBuilder::new(builder);
            t.add_listSize(*size);
            (Type::FixedSizeList, t.finish().as_union_value())
        }
        DataType::Map(_, sorted) => {
            let mut t = rtdb_arrow_ipc::MapBuilder::new(builder);
            t.add_keysSorted(*sorted);
            (Type::Map, t.finish().as_union_value())
        }
        _ => return None,
    })
}

fn encode_nested_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    data_type: &DataType,
) -> Option<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    if let Some(res) = encode_list_or_map_type(builder, data_type) { return Some(res); }
    use rtdb_arrow_ipc::Type;
    Some(match data_type {
        DataType::Struct(_) => (Type::Struct_, rtdb_arrow_ipc::Struct_Builder::new(builder).finish().as_union_value()),
        DataType::Union(fields, mode) => encode_union_type(builder, fields, mode),
        DataType::RunEndEncoded(ends, _)
            if matches!(ends.data_type(), DataType::Int16 | DataType::Int32 | DataType::Int64) =>
        {
            (Type::RunEndEncoded, rtdb_arrow_ipc::RunEndEncodedBuilder::new(builder).finish().as_union_value())
        }
        _ => return None,
    })
}

fn encode_type<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    field: &Field,
) -> Result<(rtdb_arrow_ipc::Type, WIPOffset<UnionWIPOffset>)> {
    let dt = field.data_type();
    if let Some(res) = encode_numeric_type(builder, dt) { return Ok(res); }
    if let Some(res) = encode_simple_or_binary_type(builder, dt) { return Ok(res); }
    if let Some(res) = encode_temporal_type(builder, dt) { return Ok(res); }
    if matches!(dt, DataType::Decimal32(..) | DataType::Decimal64(..) | DataType::Decimal128(..) | DataType::Decimal256(..)) {
        return encode_decimal_type(builder, field);
    }
    encode_nested_type(builder, dt)
        .ok_or_else(|| invalid(format!("Arrow type {dt} has no canonical IPC encoding")))
}

/// One body buffer before its padding to eight bytes.
enum Part {
    Bytes(Buffer),
    /// A bitmap whose last byte has bits behind the rows, and that byte without them.
    Bitmap { bytes: Buffer, last: u8 },
    ZeroOffset(usize),
    Empty,
}

impl Part {
    fn bitmap(bytes: Buffer, rows: usize) -> Self {
        match bytes.last().and_then(|last| cleaned_last_byte(*last, rows)) {
            Some(last) => Self::Bitmap { bytes, last },
            None => Self::Bytes(bytes),
        }
    }

    fn len(&self) -> usize {
        match self {
            Part::Bytes(bytes) | Part::Bitmap { bytes, .. } => bytes.len(),
            Part::ZeroOffset(width) => *width,
            Part::Empty => 0,
        }
    }
}

/// A batch's nodes and body buffers, reused across pages.
#[derive(Default)]
struct Body {
    nodes: Vec<rtdb_arrow_ipc::FieldNode>,
    buffers: Vec<rtdb_arrow_ipc::Buffer>,
    parts: Vec<Part>,
    length: i64,
    /// What the copies that the parts lend were charged.
    charges: Vec<Arc<MemoryReservation>>,
}

impl Body {
    /// Takes the columns of `page`, with nothing in them but the rows of the page.
    fn page(&mut self, schema: &Schema, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let (page, charges) = rtdb_columnar::rows_only_paid(page, memory)?;
        self.charges.extend(charges);
        for (field, column) in schema.fields().iter().zip(page.columns()) {
            self.column(field, &column.to_data(), column.null_count())?;
        }
        Ok(())
    }

    fn clear(&mut self) {
        self.nodes.clear();
        self.buffers.clear();
        self.parts.clear();
        self.charges.clear();
        self.length = 0;
    }

    fn push(&mut self, part: Part) -> Result<()> {
        let (length, next) = placed_buffer(self.length, part.len(), 8)
            .ok_or_else(|| invalid("Arrow body length exceeds the format"))?;
        self.buffers.push(rtdb_arrow_ipc::Buffer::new(self.length, length));
        self.length = next;
        self.parts.push(part);
        Ok(())
    }

    fn column(&mut self, field: &Field, data: &ArrayData, null_count: usize) -> Result<()> {
        let rows = data.len();
        let length = i64::try_from(rows).map_err(invalid)?;
        let unmarked = ColumnShape::of(data.data_type())?.nulls_without_bitmap(rows);
        let nulls = i64::try_from(unmarked.unwrap_or(null_count)).map_err(invalid)?;
        self.nodes.push(rtdb_arrow_ipc::FieldNode::new(length, nulls));
        if unmarked.is_none() {
            let gains_nulls = PATCHED_COLUMNS.contains(&field.name().as_str());
            let part = match data.nulls() {
                _ if !stores_bitmap(null_count, gains_nulls) => Part::Empty,
                Some(validity) => Part::bitmap(validity.inner().sliced(), rows),
                None => Part::bitmap(BooleanBuffer::new_set(rows).sliced(), rows),
            };
            self.push(part)?;
        }
        let fields = children(field.data_type());
        self.column_body(&fields, data, rows)
    }

    fn column_body(&mut self, fields: &[&Field], data: &ArrayData, rows: usize) -> Result<()> {
        match data.data_type() {
            DataType::Utf8 | DataType::Binary => self.bytes::<i32>(data),
            DataType::LargeUtf8 | DataType::LargeBinary => self.bytes::<i64>(data),
            DataType::Boolean => self.push(Part::bitmap(buffer_of(data, 0)?.bit_slice(data.offset(), rows), rows)),
            DataType::List(_) | DataType::Map(..) => self.list::<i32>(fields, data),
            DataType::LargeList(_) => self.list::<i64>(fields, data),
            _ => self.column_compound_or_fixed(fields, data, rows),
        }
    }

    fn column_compound_or_fixed(&mut self, fields: &[&Field], data: &ArrayData, rows: usize) -> Result<()> {
        match data.data_type() {
            DataType::FixedSizeList(_, size) => self.column_fixed_size_list(fields, data, rows, *size),
            DataType::RunEndEncoded(..) => self.column_run_end(fields, data),
            DataType::Union(_, mode) => self.column_union(fields, data, rows, *mode),
            DataType::Struct(_) | DataType::Null => self.column_struct_children(fields, data),
            data_type => self.column_fixed_width(data_type, data, rows),
        }
    }

    fn column_fixed_size_list(&mut self, fields: &[&Field], data: &ArrayData, rows: usize, size: i32) -> Result<()> {
        let size = usize::try_from(size).map_err(invalid)?;
        let child = child_of(data, 0)?.slice(data.offset() * size, rows * size);
        let field = fields.first().ok_or_else(|| invalid("Arrow list field has no child"))?;
        self.column(field, &child, child.null_count())
    }

    fn column_run_end(&mut self, fields: &[&Field], data: &ArrayData) -> Result<()> {
        let [ends_field, values_field] = fields else {
            return Err(invalid("Arrow run-end column differs from its field's children"));
        };
        let (run_ends, values) = unslice_run_end(data)?;
        self.column(ends_field, &run_ends, run_ends.null_count())?;
        self.column(values_field, &values, values.null_count())
    }

    fn column_union(&mut self, fields: &[&Field], data: &ArrayData, rows: usize, mode: UnionMode) -> Result<()> {
        let offset = data.offset();
        self.push(Part::Bytes(buffer_of(data, 0)?.slice_with_length(offset, rows)))?;
        if mode == UnionMode::Dense {
            let width = size_of::<i32>();
            self.push(Part::Bytes(buffer_of(data, 1)?.slice_with_length(offset * width, rows * width)))?;
        }
        if !canonical_step::child_count_matches(fields.len(), data.child_data().len()) {
            return Err(invalid("Arrow column differs from its field's children"));
        }
        for (field, child) in fields.iter().zip(data.child_data()) {
            if mode == UnionMode::Sparse {
                let child = child.slice(offset, rows);
                self.column(field, &child, child.null_count())?;
            } else {
                self.column(field, child, child.null_count())?;
            }
        }
        Ok(())
    }

    fn column_struct_children(&mut self, fields: &[&Field], data: &ArrayData) -> Result<()> {
        if !canonical_step::child_count_matches(fields.len(), data.child_data().len()) {
            return Err(invalid("Arrow column differs from its field's children"));
        }
        for (field, child) in fields.iter().zip(data.child_data()) {
            self.column(field, child, child.null_count())?;
        }
        Ok(())
    }

    fn column_fixed_width(&mut self, data_type: &DataType, data: &ArrayData, rows: usize) -> Result<()> {
        let Some(BufferSpec::FixedWidth { byte_width, .. }) = arrow_data::layout(data_type).buffers.into_iter().next()
        else {
            return Err(invalid(format!("Arrow type {data_type} has no canonical IPC encoding")));
        };
        let buffer = buffer_of(data, 0)?;
        let wanted = rows * byte_width;
        let values = if canonical_step::fixed_width_needs_slice(data.offset(), wanted, buffer.len()) {
            let (start, len) = canonical_step::fixed_width_slice_bounds(data.offset(), wanted, byte_width, buffer.len())
                .ok_or_else(|| invalid("Arrow fixed-width buffer offset exceeds its length"))?;
            buffer.slice_with_length(start, len)
        } else {
            buffer.clone()
        };
        self.push(Part::Bytes(values))
    }

    fn bytes<O: OffsetSizeTrait>(&mut self, data: &ArrayData) -> Result<()> {
        if data.is_empty() {
            self.push(Part::ZeroOffset(size_of::<O>()))?;
            return self.push(Part::Empty);
        }
        let (offsets, start, length) = rebase::<O>(data)?;
        self.push(Part::Bytes(offsets))?;
        self.push(Part::Bytes(buffer_of(data, 1)?.slice_with_length(start, length)))
    }

    fn list<O: OffsetSizeTrait>(&mut self, fields: &[&Field], data: &ArrayData) -> Result<()> {
        let field = fields.first().ok_or_else(|| invalid("Arrow list field has no child"))?;
        let child = if data.is_empty() {
            self.push(Part::ZeroOffset(size_of::<O>()))?;
            child_of(data, 0)?.slice(0, 0)
        } else {
            let (offsets, start, length) = rebase::<O>(data)?;
            self.push(Part::Bytes(offsets))?;
            child_of(data, 0)?.slice(start, length)
        };
        self.column(field, &child, child.null_count())
    }

    fn message(&self, rows: usize) -> Result<Vec<u8>> {
        self.message_of_length(rows, self.length)
    }

    /// FlatBuffer construction order matches `RecordSpans::metadata()` byte-for-byte.
    fn message_of_length(&self, rows: usize, length: i64) -> Result<Vec<u8>> {
        let mut builder = FlatBufferBuilder::new();
        let buffers = builder.create_vector(&self.buffers);
        let nodes = builder.create_vector(&self.nodes);
        let mut table = rtdb_arrow_ipc::RecordBatchBuilder::new(&mut builder);
        table.add_length(i64::try_from(rows).map_err(invalid)?);
        table.add_nodes(nodes);
        table.add_buffers(buffers);
        let header = table.finish();
        Ok(message(builder, VERSION, MessageHeader::RecordBatch, header.as_union_value(), length))
    }

    fn write(&self, sink: &mut impl Write) -> io::Result<()> {
        for part in &self.parts {
            match part {
                Part::Bytes(bytes) => sink.write_all(bytes)?,
                Part::Bitmap { bytes, last } => write_with_last_byte(sink, bytes, *last)?,
                Part::ZeroOffset(width) => sink.write_all(zeros(*width))?,
                Part::Empty => {}
            }
            sink.write_all(zeros(canonical_step::align8_padding(part.len())))?;
        }
        Ok(())
    }
}

fn rebase<O: OffsetSizeTrait>(data: &ArrayData) -> Result<(Buffer, usize, usize)> {
    let offsets = buffer_of(data, 0)?;
    let slice = offsets.typed_data::<O>().get(data.offset()..data.offset() + data.len() + 1).unwrap_or_default();
    let (Some(&first), Some(&last)) = (slice.first(), slice.last()) else {
        return Err(invalid("Arrow column has fewer offsets than rows"));
    };
    let (first, last) = (first.as_usize(), last.as_usize());
    let falls = || invalid("Arrow offsets fall or exceed their width");
    let rebased = if first == 0 {
        let (byte_offset, byte_len) = canonical_step::rebase_zero_slice_bounds(data.offset(), data.len(), size_of::<O>())
            .ok_or_else(falls)?;
        offsets.slice_with_length(byte_offset, byte_len)
    } else {
        let moved = slice.iter().map(|offset| moved_offset(offset.as_usize(), first, 0).and_then(O::from_usize));
        Buffer::from_vec(moved.collect::<Option<Vec<O>>>().ok_or_else(falls)?)
    };
    Ok((rebased, first, moved_offset(last, first, 0).ok_or_else(falls)?))
}

fn unslice_run_end(data: &ArrayData) -> Result<(ArrayData, ArrayData)> {
    let [run_ends, values] = data.child_data() else {
        return Err(invalid("Arrow run-end column differs from its field's children"));
    };
    if data.is_empty() {
        return Ok((run_ends.slice(0, 0), values.slice(0, 0)));
    }
    match run_ends.data_type() {
        DataType::Int16 => unslice_runs::<Int16Type>(data, run_ends, values),
        DataType::Int32 => unslice_runs::<Int32Type>(data, run_ends, values),
        DataType::Int64 => unslice_runs::<Int64Type>(data, run_ends, values),
        other => Err(invalid(format!("Arrow run-end index type {other} is unsupported"))),
    }
}

fn unslice_runs<R: RunEndIndexType>(
    data: &ArrayData,
    run_ends: &ArrayData,
    values: &ArrayData,
) -> Result<(ArrayData, ArrayData)> {
    let buffer =
        run_ends.buffers().first().ok_or_else(|| invalid("Arrow run-ends child has no buffer"))?;
    let all = buffer
        .typed_data::<R::Native>()
        .get(run_ends.offset()..run_ends.offset() + run_ends.len())
        .ok_or_else(|| invalid("Arrow run-ends buffer is shorter than its child"))?;
    let max_value =
        all.last().copied().ok_or_else(|| invalid("Non-empty run-end column has no runs"))?.to_usize();
    if canonical_step::run_end_is_unsliced(data.offset(), max_value, data.len()) {
        return Ok((run_ends.clone(), values.clone()));
    }
    let start = data.offset();
    let end = super::allocation_add(start, data.len())?;
    let outside = || invalid("Arrow run-end slice exceeds its physical runs");
    let runs = runs_of_rows(all, start, end, |run_end| run_end.as_usize())
        .filter(|runs| runs.end <= values.len()).ok_or_else(outside)?;
    let physical = runs.len();
    let selected = all.get(runs.clone()).ok_or_else(outside)?;
    let rebased = run_ends_within(selected, start, end, |run_end| run_end.as_usize(), R::Native::from_usize)
        .ok_or_else(|| invalid("Arrow run-end length exceeds index width"))?;
    let new_ends = ArrayData::builder(R::DATA_TYPE)
        .len(physical)
        .add_buffer(Buffer::from_vec(rebased))
        .build()
        .map_err(invalid)?;
    Ok((new_ends, values.slice(runs.start, physical)))
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{
        ArrayRef, BooleanArray, Int32Array, Int64Array, ListArray, RecordBatch, RunArray,
        StringArray, types::{Int32Type, Int64Type},
    };
    use arrow_schema::{DataType, Field, Schema};

    use super::*;
    use crate::{ArrowStream, FileReader, arrow_tail::footer_in, write_file, write_stream_to};

    #[test]
    fn canonical_file_and_stream_round_trip_scalars_lists_and_run_ends() {
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(3)]));
        let texts: ArrayRef = Arc::new(StringArray::from(vec![Some("a"), Some(""), None]));
        let bools: ArrayRef = Arc::new(BooleanArray::from(vec![true, false, true]).slice(1, 2));
        let lists: ArrayRef = Arc::new(ListArray::from_iter_primitive::<Int64Type, _, _>(vec![
            Some(vec![Some(10), None]),
            None,
            Some(vec![]),
        ]));
        let runs: ArrayRef = Arc::new(
            RunArray::<Int32Type>::try_new(
                &Int32Array::from(vec![2, 3]),
                &Int64Array::from(vec![Some(7), None]),
            )
            .unwrap(),
        );
        let schema = Arc::new(Schema::new(vec![
            Field::new("i", ints.data_type().clone(), true),
            Field::new("s", texts.data_type().clone(), true),
            Field::new("l", lists.data_type().clone(), true),
            Field::new("r", runs.data_type().clone(), false),
        ]));
        let batch = RecordBatch::try_new(Arc::clone(&schema), vec![ints, texts, lists, runs]).unwrap();

        let file_bytes = write_file(&schema, std::slice::from_ref(&batch), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let place = footer_in(&file_bytes).unwrap();
        let footer = rtdb_arrow_ipc::root_as_footer(&file_bytes[place.clone()]).unwrap();
        let file = FileReader::from_footer(
            io::Cursor::new(file_bytes.clone()), footer, place.start as u64, None::<fn(std::ops::Range<u64>) -> Option<bytes::Bytes>>,
        ).unwrap();
        let decoded: Vec<_> = file.collect::<Result<_>>().unwrap();
        assert_eq!(decoded, vec![batch.clone()]);

        let stream_bytes = write_stream_to(&schema, [&batch], Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        assert_eq!(&stream_bytes[stream_bytes.len() - 8..], &EOS_MARKER);
        let stream = ArrowStream::open(stream_bytes.into(), None).unwrap();
        let decoded: Vec<_> = stream.collect::<Result<_>>().unwrap();
        assert_eq!(decoded, vec![batch]);

        let bool_schema = Arc::new(Schema::new(vec![Field::new("b", DataType::Boolean, false)]));
        let bool_batch = RecordBatch::try_new(Arc::clone(&bool_schema), vec![bools]).unwrap();
        let bool_stream = write_stream_to(&bool_schema, [&bool_batch], Vec::new(), &rtdb_budget::memory::MemoryBudget::new(1 << 30)).unwrap();
        let decoded: Vec<_> = ArrowStream::open(bool_stream.into(), None).unwrap().collect::<Result<_>>().unwrap();
        assert_eq!(decoded, vec![bool_batch]);
    }

    #[test]
    fn padded_record_batch_pads_to_exact_footer_lengths_and_rejects_overflow() {
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let page = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![Some(1), Some(2)]))],
        )
        .unwrap();
        let mut raw = Vec::new();
        let (meta_len, body_len) = encode_record_batch(&schema, &page, &MemoryBudget::new(1 << 20), &mut raw).unwrap();
        let padded = encode_padded_record_batch(&schema, &page, meta_len + 16, body_len + 24, &MemoryBudget::new(1 << 20)).unwrap();
        assert_eq!(padded.len(), (meta_len as usize + 16) + (body_len as usize + 24));
        assert!(padded[padded.len() - 24..].iter().all(|&b| b == 0));

        let err = encode_padded_record_batch(&schema, &page, meta_len, body_len - 8, &MemoryBudget::new(1 << 20)).unwrap_err();
        assert_eq!(err.code.name, "rtdb.format/patched-page-outgrown");
    }
}
