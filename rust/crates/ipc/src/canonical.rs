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
use rtdb_arrow_ipc::{MessageHeader, Type};
use arrow_schema::{ArrowError, DataType, Field, Schema, UnionMode};
use flatbuffers::{FlatBufferBuilder, ForwardsUOffset, UnionWIPOffset, Vector, WIPOffset};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{run_ends_within, runs_of_rows};
use rtdb_storage_encoding::decimal_arrow::{
    INTERNAL_DECIMAL_PRECISION_KEY, INTERNAL_DECIMAL_SCALE_KEY, decimal_field_parameters,
};
use rtdb_value::error::{Anomaly, Result};
use rtdb_storage_encoding::column_type::ColumnKind;
use rtdb_storage_encoding::extension::{EXTENSION_METADATA_KEY, EXTENSION_NAME_KEY};

use super::{
    buffer_of, buffers::row_offsets, canonical_step, child_of, column_shape::ColumnShape, invalid, patch_room::stores_bitmap,
    slice_rules::{cleaned_last_byte, moved_offset}, type_children::child_fields,
    type_rules_step::{BodyWalk, Encoding, Extent, Number, Temporal, body_walk, encoding}, zeros,
};

const VERSION: i16 = rtdb_arrow_ipc::MetadataVersion::V5.0;
/// The columns that a stored page can lose values of after it was written. Their validity bitmaps are written even where no
/// value is null, so that a patched page keeps the layout of the one that it replaces.
pub const PATCHED_COLUMNS: [&str; 1] = ["_delete_units"];
pub const FILE_MAGIC: &[u8; 6] = b"ARROW1";
pub use rtdb_columnar::ipc::framing::END_OF_STREAM as EOS_MARKER;
use rtdb_columnar::ipc::{framing::MessagePrefix, message_frame::placed_buffer, message_place::refilled_metadata};

/// Whether every field of `schema` is encoded directly by the canonical RTDB IPC encoder.
pub fn supports(schema: &Schema) -> bool {
    schema.fields().iter().all(|field| supports_data_type(field.data_type()))
}

fn supports_data_type(value: &DataType) -> bool {
    ColumnKind::of(value).and_then(encoding).is_some() && child_fields(value).all(|child| supports_data_type(child.data_type()))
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
        for child in child_fields(field.data_type()) {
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
    let dictionaries = rtdb_arrow_ipc::create_struct_vector::<rtdb_arrow_ipc::Block>(&mut builder, &[]);
    let batches = rtdb_arrow_ipc::create_struct_vector(&mut builder, blocks);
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

fn key_values<'b>(
    builder: &mut FlatBufferBuilder<'b>,
    metadata: &arrow_schema::Metadata,
    field: bool,
) -> WIPOffset<Vector<'b, ForwardsUOffset<rtdb_arrow_ipc::KeyValue<'b>>>> {
    let mut values: Vec<(&String, &String)> = metadata.iter()
        .filter(|(key, _)| canonical_step::include_metadata_entry(field, reserved(key.as_str())))
        .collect();
    values.sort_by_key(|&(key, _)| {
        let key = key.as_str();
        (canonical_step::metadata_key_group(key == EXTENSION_NAME_KEY, key == EXTENSION_METADATA_KEY), key)
    });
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
    let children = child_fields(field.data_type())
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

fn encode_decimal_type(builder: &mut FlatBufferBuilder<'_>, field: &Field) -> Result<TypeTable> {
    let parameters = decimal_field_parameters(field)?
        .ok_or_else(|| invalid("Arrow decimal field has no parameters"))?;
    let mut t = rtdb_arrow_ipc::DecimalBuilder::new(builder);
    t.add_precision(parameters.precision);
    t.add_scale(parameters.scale);
    t.add_bitWidth(i32::from(parameters.bit_width));
    Ok((Type::Decimal, t.finish().as_union_value()))
}

type TypeTable = (Type, WIPOffset<UnionWIPOffset>);

/// The tags of a union's legs, where they are not their places.
fn stated_leg_ids(data_type: &DataType) -> Option<Vec<i32>> {
    let DataType::Union(legs, _) = data_type else { return None; };
    let ids: Vec<i32> = legs.iter().map(|(id, _)| i32::from(id)).collect();
    let identity = ids.iter().enumerate().all(|(index, id)| usize::try_from(*id) == Ok(index));
    (!identity).then_some(ids)
}

fn encode_union_type(builder: &mut FlatBufferBuilder<'_>, data_type: &DataType, dense: bool) -> TypeTable {
    let ids = stated_leg_ids(data_type).map(|ids| builder.create_vector(&ids));
    let mut t = rtdb_arrow_ipc::UnionBuilder::new(builder);
    t.add_mode(if dense { rtdb_arrow_ipc::UnionMode::Dense } else { rtdb_arrow_ipc::UnionMode::Sparse });
    if let Some(ids) = ids { t.add_typeIds(ids); }
    (Type::Union, t.finish().as_union_value())
}

fn encode_extent(builder: &mut FlatBufferBuilder<'_>, data_type: &DataType, extent: Extent) -> TypeTable {
    match extent {
        Extent::Bytes { width } => encode_fixed_bytes(builder, width),
        Extent::List { size } => encode_fixed_list(builder, size),
        Extent::Map { sorted } => encode_map(builder, sorted),
        Extent::Union { dense } => encode_union_type(builder, data_type, dense),
    }
}

fn encode_fixed_bytes(builder: &mut FlatBufferBuilder<'_>, width: i32) -> TypeTable {
    let mut t = rtdb_arrow_ipc::FixedSizeBinaryBuilder::new(builder);
    t.add_byteWidth(width);
    (Type::FixedSizeBinary, t.finish().as_union_value())
}

fn encode_fixed_list(builder: &mut FlatBufferBuilder<'_>, size: i32) -> TypeTable {
    let mut t = rtdb_arrow_ipc::FixedSizeListBuilder::new(builder);
    t.add_listSize(size);
    (Type::FixedSizeList, t.finish().as_union_value())
}

fn encode_map(builder: &mut FlatBufferBuilder<'_>, sorted: bool) -> TypeTable {
    let mut t = rtdb_arrow_ipc::MapBuilder::new(builder);
    t.add_keysSorted(sorted);
    (Type::Map, t.finish().as_union_value())
}

fn encode_number(builder: &mut FlatBufferBuilder<'_>, number: Number) -> TypeTable {
    match number {
        Number::Int { width, signed } => {
            let mut t = rtdb_arrow_ipc::IntBuilder::new(builder);
            t.add_bitWidth(width);
            t.add_is_signed(signed);
            (Type::Int, t.finish().as_union_value())
        }
        Number::Float { precision } => {
            let mut t = rtdb_arrow_ipc::FloatingPointBuilder::new(builder);
            t.add_precision(rtdb_arrow_ipc::Precision(precision));
            (Type::FloatingPoint, t.finish().as_union_value())
        }
    }
}

fn encode_temporal(builder: &mut FlatBufferBuilder<'_>, data_type: &DataType, temporal: Temporal) -> TypeTable {
    match temporal {
        Temporal::Date { unit } => encode_date(builder, unit),
        Temporal::Time { unit, width } => encode_time(builder, unit, width),
        Temporal::Timestamp { unit } => encode_timestamp(builder, data_type, unit),
        Temporal::Duration { unit } => encode_duration(builder, unit),
        Temporal::Interval { unit } => encode_interval(builder, unit),
    }
}

fn encode_date(builder: &mut FlatBufferBuilder<'_>, unit: i16) -> TypeTable {
    let mut t = rtdb_arrow_ipc::DateBuilder::new(builder);
    t.add_unit(rtdb_arrow_ipc::DateUnit(unit));
    (Type::Date, t.finish().as_union_value())
}

fn encode_time(builder: &mut FlatBufferBuilder<'_>, unit: i16, width: i32) -> TypeTable {
    let mut t = rtdb_arrow_ipc::TimeBuilder::new(builder);
    t.add_unit(rtdb_arrow_ipc::TimeUnit(unit));
    t.add_bitWidth(width);
    (Type::Time, t.finish().as_union_value())
}

fn encode_timestamp(builder: &mut FlatBufferBuilder<'_>, data_type: &DataType, unit: i16) -> TypeTable {
    let zone = match data_type { DataType::Timestamp(_, zone) => zone.as_deref().filter(|zone| !zone.is_empty()), _ => None };
    let zone = zone.map(|zone| builder.create_string(zone));
    let mut t = rtdb_arrow_ipc::TimestampBuilder::new(builder);
    t.add_unit(rtdb_arrow_ipc::TimeUnit(unit));
    if let Some(zone) = zone { t.add_timezone(zone); }
    (Type::Timestamp, t.finish().as_union_value())
}

fn encode_duration(builder: &mut FlatBufferBuilder<'_>, unit: i16) -> TypeTable {
    let mut t = rtdb_arrow_ipc::DurationBuilder::new(builder);
    t.add_unit(rtdb_arrow_ipc::TimeUnit(unit));
    (Type::Duration, t.finish().as_union_value())
}

fn encode_interval(builder: &mut FlatBufferBuilder<'_>, unit: i16) -> TypeTable {
    let mut t = rtdb_arrow_ipc::IntervalBuilder::new(builder);
    t.add_unit(rtdb_arrow_ipc::IntervalUnit(unit));
    (Type::Interval, t.finish().as_union_value())
}

/// The tag of a type and the table that states it, by the rule of [`encoding`].
fn encode_type(builder: &mut FlatBufferBuilder<'_>, field: &Field) -> Result<TypeTable> {
    let dt = field.data_type();
    let table = ColumnKind::of(dt).and_then(encoding).ok_or_else(|| invalid(format!("Arrow type {dt} has no canonical IPC encoding")))?;
    match table {
        // A table without fields is the same whatever it is a table of.
        Encoding::Bare(tag) => Ok((Type(tag), rtdb_arrow_ipc::NullBuilder::new(builder).finish().as_union_value())),
        Encoding::Number(number) => Ok(encode_number(builder, number)),
        Encoding::Temporal(temporal) => Ok(encode_temporal(builder, dt, temporal)),
        Encoding::Extent(extent) => Ok(encode_extent(builder, dt, extent)),
        Encoding::Decimal => encode_decimal_type(builder, field),
    }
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

    fn write(&self, sink: &mut impl Write) -> io::Result<()> {
        match self {
            Part::Bytes(bytes) => sink.write_all(bytes),
            Part::Bitmap { bytes, last } => write_with_last_byte(sink, bytes, *last),
            Part::ZeroOffset(width) => sink.write_all(zeros(*width)),
            Part::Empty => Ok(()),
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
        if unmarked.is_none() { self.validity(field, data, null_count)?; }
        let fields: Vec<&Field> = child_fields(field.data_type()).map(|child| child.as_ref()).collect();
        self.column_body(&fields, data, rows)
    }

    /// The bitmap of a column that has one in its layout, or an empty buffer where no row can be null.
    fn validity(&mut self, field: &Field, data: &ArrayData, null_count: usize) -> Result<()> {
        let rows = data.len();
        let gains_nulls = PATCHED_COLUMNS.contains(&field.name().as_str());
        self.push(match data.nulls() {
            _ if !stores_bitmap(null_count, gains_nulls) => Part::Empty,
            Some(validity) => Part::bitmap(validity.inner().sliced(), rows),
            None => Part::bitmap(BooleanBuffer::new_set(rows).sliced(), rows),
        })
    }

    fn column_body(&mut self, fields: &[&Field], data: &ArrayData, rows: usize) -> Result<()> {
        let kind = ColumnKind::of(data.data_type()).ok_or_else(|| invalid("Arrow column has a type that no column has"))?;
        match body_walk(kind) {
            BodyWalk::Bits => self.push(Part::bitmap(buffer_of(data, 0)?.bit_slice(data.offset(), rows), rows)),
            BodyWalk::Offsets { wide: false, lists } => self.offsets::<i32>(fields, data, lists),
            BodyWalk::Offsets { wide: true, lists } => self.offsets::<i64>(fields, data, lists),
            BodyWalk::Nested => self.column_nested(fields, data, rows),
            BodyWalk::Fixed => self.column_fixed_width(data.data_type(), data, rows),
        }
    }

    fn offsets<O: OffsetSizeTrait>(&mut self, fields: &[&Field], data: &ArrayData, lists: bool) -> Result<()> {
        if lists { self.list::<O>(fields, data) } else { self.bytes::<O>(data) }
    }

    fn column_nested(&mut self, fields: &[&Field], data: &ArrayData, rows: usize) -> Result<()> {
        match data.data_type() {
            DataType::FixedSizeList(_, size) => self.column_fixed_size_list(fields, data, rows, *size),
            DataType::RunEndEncoded(..) => self.column_run_end(fields, data),
            DataType::Union(_, mode) => self.column_union(fields, data, rows, *mode),
            _ => self.column_children(fields, data.child_data()),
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

    /// The legs of a dense union are stored whole, since its offsets select their rows. Those of a sparse one have its rows.
    fn column_union(&mut self, fields: &[&Field], data: &ArrayData, rows: usize, mode: UnionMode) -> Result<()> {
        let offset = data.offset();
        self.push(Part::Bytes(buffer_of(data, 0)?.slice_with_length(offset, rows)))?;
        if mode == UnionMode::Dense {
            let width = size_of::<i32>();
            self.push(Part::Bytes(buffer_of(data, 1)?.slice_with_length(offset * width, rows * width)))?;
            return self.column_children(fields, data.child_data());
        }
        let legs: Vec<_> = data.child_data().iter().map(|leg| leg.slice(offset, rows)).collect();
        self.column_children(fields, &legs)
    }

    fn column_children(&mut self, fields: &[&Field], children: &[ArrayData]) -> Result<()> {
        if !canonical_step::child_count_matches(fields.len(), children.len()) {
            return Err(invalid("Arrow column differs from its field's children"));
        }
        for (field, child) in fields.iter().zip(children) {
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
        let buffers = rtdb_arrow_ipc::create_struct_vector(&mut builder, &self.buffers);
        let nodes = rtdb_arrow_ipc::create_struct_vector(&mut builder, &self.nodes);
        let mut table = rtdb_arrow_ipc::RecordBatchBuilder::new(&mut builder);
        table.add_length(i64::try_from(rows).map_err(invalid)?);
        table.add_nodes(nodes);
        table.add_buffers(buffers);
        let header = table.finish();
        Ok(message(builder, VERSION, MessageHeader::RecordBatch, header.as_union_value(), length))
    }

    fn write(&self, sink: &mut impl Write) -> io::Result<()> {
        for part in &self.parts {
            part.write(sink)?;
            sink.write_all(zeros(canonical_step::align8_padding(part.len())))?;
        }
        Ok(())
    }
}

/// The offsets of a column's rows from zero, with the first value that they select and how many.
fn rebase<O: OffsetSizeTrait>(data: &ArrayData) -> Result<(Buffer, usize, usize)> {
    let (slice, first, last) = row_offsets::<O>(data)?;
    let falls = || invalid("Arrow offsets fall or exceed their width");
    let rebased = if first == 0 {
        let (byte_offset, byte_len) = canonical_step::rebase_zero_slice_bounds(data.offset(), data.len(), size_of::<O>())
            .ok_or_else(falls)?;
        buffer_of(data, 0)?.slice_with_length(byte_offset, byte_len)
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
    unslice_by_width(data, run_ends, values)
}

fn unslice_by_width(data: &ArrayData, run_ends: &ArrayData, values: &ArrayData) -> Result<(ArrayData, ArrayData)> {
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
