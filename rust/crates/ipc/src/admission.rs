//! Arrow IPC layout inspection, memory admission bounds, and stream admission.

use std::collections::BTreeMap;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_buffer::Buffer;
use bytes::Bytes;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, UnionMode};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_columnar::{FundedAllocation, FundedBatch, FundedColumn};
use rtdb_value::error::{Anomaly, Result};

pub use crate::buffers::{addressable, allocation_add, allocation_mul};
pub use crate::framing::{
    BufferLayoutError, Lz4FrameError, NOT_A_COUNT, StreamFrame, check_lz4_frame, checked_buffer_layout,
    compressed_buffer_length, decoded_buffer_span, stream_message, validate_lz4_batch, validate_lz4_frame,
    validate_lz4_lengths, visit_stream_frames,
};

use crate::arrow_tail::footer_in;
use crate::file_block::FileBlock;

use super::{
    read_step,
    admission_step::{self, BlockMismatch},
    allocation::{
        BlockCopies, FrameCost, StreamCost, arrow_descriptors, decoded_buffer_bound, full_bound, message_base, metadata_bound,
        opening_bound, row_descriptors,
    },
    decoded_schema,
    file_layout::{block_header, file_block, read_footer_place},
    retained::sole_grant, invalid, nulls, read_error, type_children::child_types, within,
    read::{
        OwnedStream, StreamSource, decode_schema_message, revalidate_normalized_message,
        stream_batch_header, stream_batch_needs_normalization, validate_decimal_metadata,
    },
};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileLayout {
    pub footer_encoded_bytes: usize,
    pub dictionary_encoded_bytes: usize,
    pub page_encoded_bytes: Vec<usize>,
    pub dictionary_decoding_bound: usize,
    pub page_decoding_bounds: Vec<usize>,
    pub uncompressed: bool,
}

impl FileLayout {
    /// Reserve this bound while the reader, its dictionaries or its schema remain reachable.
    pub fn opening_allocation_bound(&self) -> Result<usize> {
        addressable(opening_bound(self.footer_encoded_bytes, self.dictionary_decoding_bound))
    }

    /// Reserve this bound while retaining every decoded batch, dictionary and schema from a file of metadata. The nodes that
    /// its reader builds from the pages are counted as eight times their encoded bytes.
    pub fn full_allocation_bound(&self) -> Result<usize> {
        addressable(full_bound(self.opening_allocation_bound()?, &self.page_decoding_bounds, &self.page_encoded_bytes))
    }
}

pub fn inspect_file<R: Read + Seek + ?Sized>(reader: &mut R) -> Result<FileLayout> {
    inspect_file_reserved(reader, |_| Ok(()))
}

/// Acquires a caller-owned guard before each footer or message allocation and retains it while those bytes are inspected.
pub fn inspect_file_reserved<R: Read + Seek + ?Sized, G>(reader: &mut R, mut reserve: impl FnMut(usize) -> Result<G>) -> Result<FileLayout> {
    let Range { start: footer_start, end } = read_footer_place(reader)?;
    let footer_length = usize::try_from(end - footer_start).map_err(invalid)?;
    let _footer = reserve(admission_step::footer_reserve_bound(footer_length).ok_or_else(|| invalid("Arrow inspection allocation overflow"))?)?;
    reader.seek(SeekFrom::Start(footer_start)).map_err(read_error)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(footer_length).map_err(invalid)?;
    bytes.resize(footer_length, 0);
    reader.read_exact(&mut bytes).map_err(read_error)?;
    let footer = rtdb_arrow_ipc::root_as_footer(&bytes).map_err(invalid)?;
    validate_decimal_metadata(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?)?;
    let mut layout = FileLayout::empty(footer_length);
    for (block, dictionary) in footer_blocks(&footer) {
        let extent = data_block(block, footer_start)?;
        let metadata_length = usize::try_from(extent.metadata_length()).map_err(invalid)?;
        let _message = reserve(metadata_length)?;
        let mut metadata = vec![0; metadata_length];
        reader.seek(SeekFrom::Start(extent.metadata().start)).map_err(read_error)?;
        reader.read_exact(&mut metadata).map_err(read_error)?;
        let header = block_header(&metadata)?;
        let message = rtdb_arrow_ipc::root_as_message(within(&metadata, header.clone())?).map_err(invalid)?;
        layout.add_block(reader, extent, header.end, dictionary, &message)?;
    }
    Ok(layout)
}

pub fn footer_blocks<'a>(footer: &rtdb_arrow_ipc::Footer<'a>) -> impl Iterator<Item = (&'a rtdb_arrow_ipc::Block, bool)> {
    footer.dictionaries().into_iter().flatten().map(|block| (block, true))
        .chain(footer.recordBatches().into_iter().flatten().map(|block| (block, false)))
}

pub fn data_block(block: &rtdb_arrow_ipc::Block, footer_start: u64) -> Result<FileBlock> {
    file_block(block, 0..footer_start).map_err(invalid)
}

impl FileLayout {
    pub fn empty(footer_length: usize) -> Self {
        Self { footer_encoded_bytes: admission_step::footer_encoded_bytes(footer_length), dictionary_encoded_bytes: 0, page_encoded_bytes: Vec::new(),
            dictionary_decoding_bound: 0, page_decoding_bounds: Vec::new(), uncompressed: true }
    }

    pub fn add_block(
        &mut self, reader: &mut (impl Read + Seek + ?Sized), extent: FileBlock, header_end: usize,
        dictionary: bool, message: &rtdb_arrow_ipc::Message<'_>,
    ) -> Result<()> {
        let metadata_length = usize::try_from(extent.metadata_length()).map_err(invalid)?;
        let body_length = usize::try_from(extent.body_length()).map_err(invalid)?;
        let message_length = usize::try_from(message.bodyLength()).map_err(invalid)?;
        let kind = message.header_as_dictionary_batch().is_some();
        if let Some(fault) = admission_step::block_mismatch(header_end, metadata_length, dictionary, kind, message_length, body_length) {
            return Err(mismatched(fault));
        }
        let body_start = extent.metadata().end;
        let bound = block_message_bound(message, metadata_length, body_length, |start| stated_length(reader, body_start, start))?;
        self.count_block(message, allocation_add(metadata_length, body_length)?, bound)
    }

    /// Adds a block of `size` bytes, whose decoding takes `bound`, to the pages or to the dictionaries.
    fn count_block(&mut self, message: &rtdb_arrow_ipc::Message<'_>, size: usize, bound: usize) -> Result<()> {
        if let Some(batch) = message.header_as_record_batch() {
            self.uncompressed &= batch.compression().is_none();
            self.page_encoded_bytes.push(size);
            self.page_decoding_bounds.push(bound);
            return Ok(());
        }
        let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Arrow data block has no record batch"))?;
        self.uncompressed &= dictionary.data().ok_or_else(|| invalid("Arrow dictionary has no batch"))?.compression().is_none();
        self.dictionary_encoded_bytes = allocation_add(self.dictionary_encoded_bytes, size)?;
        self.dictionary_decoding_bound = allocation_add(self.dictionary_decoding_bound, bound)?;
        Ok(())
    }
}

fn mismatched(fault: BlockMismatch) -> Anomaly {
    invalid(match fault {
        BlockMismatch::Header => "Arrow block header exceeds its metadata",
        BlockMismatch::Kind => "Arrow block type differs from its footer inventory",
        BlockMismatch::BodyLength => "Arrow block and message body lengths differ",
    })
}

/// The decoded length that a compressed buffer states at `start` in the body of a block.
fn stated_length(reader: &mut (impl Read + Seek + ?Sized), body_start: u64, start: usize) -> Result<i64> {
    let position = body_start.checked_add(start as u64).ok_or_else(|| invalid("Arrow buffer offset overflow"))?;
    reader.seek(SeekFrom::Start(position)).map_err(read_error)?;
    let mut bytes = [0; 8];
    reader.read_exact(&mut bytes).map_err(read_error)?;
    Ok(i64::from_le_bytes(bytes))
}

struct AdmittedFrame<'a> {
    source: StreamSource<'a>,
    frame: StreamFrame<'a>,
    storage: usize,
}

pub struct StreamAdmission<'a> {
    frames: Result<PaidVec<AdmittedFrame<'a>>>,
    cost: StreamCost,
    bufferless_fields: Option<usize>,
}

impl<'a> StreamAdmission<'a> {
    pub fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { frames: Ok(PaidVec::new(memory)), cost: StreamCost::none(), bufferless_fields: None }
    }

    pub fn new_with_schema(memory: &Arc<MemoryBudget>, schema: &Schema) -> Self {
        let bufferless_fields = schema.fields().iter()
            .all(|field| matches!(field.data_type(), DataType::Null))
            .then_some(schema.fields().len());
        Self { frames: Ok(PaidVec::new(memory)), cost: StreamCost::none(), bufferless_fields }
    }

    fn push_schema_cost(&mut self, schema: rtdb_arrow_ipc::Schema<'_>, header_work: usize) -> Result<FrameCost> {
        let cost = FrameCost::schema(stream_schema_bound(schema, header_work)?);
        self.bufferless_fields = schema.fields().and_then(|fields| {
            fields.iter().all(|field| field.type_type() == rtdb_arrow_ipc::Type::Null && field.dictionary().is_none())
                .then_some(fields.len())
        });
        Ok(cost)
    }

    fn push_batch_cost(
        &self,
        message: &rtdb_arrow_ipc::Message<'_>,
        batch: rtdb_arrow_ipc::RecordBatch<'_>,
        body: &[u8],
        mut cost: FrameCost,
    ) -> Result<FrameCost> {
        let workspace = codec_workspace(batch)?;
        cost = addressable(cost.batch(self.descriptors(message, batch, body)?, workspace))?;
        visit_decoded_buffer_lengths(batch, body.len(), |start| compressed_buffer_length(body, start), |decoded| {
            cost = addressable(cost.buffer(decoded))?;
            Ok(())
        })?;
        Ok(cost)
    }

    /// What the descriptors of a batch take. A batch of nothing but Null columns has one for each field and no buffer.
    fn descriptors(&self, message: &rtdb_arrow_ipc::Message<'_>, batch: rtdb_arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<usize> {
        let record = message.header_type() == rtdb_arrow_ipc::MessageHeader::RecordBatch;
        let bufferless = batch.buffers().is_some_and(|buffers| buffers.is_empty());
        let nodes = batch.nodes().map(|nodes| nodes.len());
        match self.bufferless_fields {
            Some(fields) if admission_step::null_batch_fast_path(record, body.is_empty(), batch.compression().is_none(), bufferless, nodes == Some(fields)) =>
                allocation_mul(fields, addressable(arrow_descriptors(0))?),
            _ => record_batch_descriptor_bound(batch),
        }
    }

    /// What one frame takes. A schema also says whether the batches behind it can have buffers.
    fn frame_cost(&mut self, source: StreamSource<'a>, frame: &StreamFrame<'a>, body: &[u8]) -> Result<FrameCost> {
        let message = &frame.message;
        let header_work = addressable(metadata_bound(frame.header.len()))?;
        let mut cost = match message.header_as_schema() {
            Some(schema) => self.push_schema_cost(schema, header_work)?,
            None => FrameCost::message(header_work),
        };
        if let Some(batch) = stream_batch_header(message) { cost = self.push_batch_cost(message, batch, body, cost)?; }
        if source.needs_copy(body, true) { cost = addressable(cost.copied(body.len()))?; }
        Ok(cost)
    }

    pub fn push(&mut self, source: StreamSource<'a>, frame: StreamFrame<'a>) -> Result<()> {
        let body = within(source.bytes(), frame.body.clone())?;
        let cost = self.frame_cost(source, &frame, body)?;
        let kind = frame.message.header_type();
        self.cost = addressable(self.cost.with(cost, kind == rtdb_arrow_ipc::MessageHeader::RecordBatch, kind == rtdb_arrow_ipc::MessageHeader::DictionaryBatch))?;
        let storage = cost.storage();
        if let Ok(frames) = &mut self.frames && let Err(error) = frames.push(AdmittedFrame { source, frame, storage }) {
            // A late malformed frame takes precedence over cache admission.
            self.frames = Err(error);
        }
        Ok(())
    }

    pub fn decode(self, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let mut frames = self.frames?.into_iter();
        let first = frames.next().ok_or_else(|| invalid("Arrow stream has no schema"))?;
        if !first.frame.body.is_empty() { return Err(invalid("Arrow schema has a body")); }
        let mut schema_charge = memory.reserve(first.storage)?;
        let schema = decoded_schema::adapt(&Arc::new(decode_schema_message(first.frame.message)?))?;
        sole_grant(&mut schema_charge)?.settle_to(retained_stream_schema_bound(&schema)?)?;
        decode_pages(frames, self.cost, first.storage, schema, schema_charge, memory)
    }

    pub fn decode_with_schema(self, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let frames = self.frames?;
        let schema_charge = memory.reserve(retained_stream_schema_bound(&schema)?)?;
        decode_pages(frames.into_iter(), self.cost, 0, schema, schema_charge, memory)
    }
}

/// Decodes the frames behind the schema under one charge for all of them. `opened` is the part of `cost` that paid for the schema.
fn decode_pages<'a>(
    frames: impl Iterator<Item = AdmittedFrame<'a>>, cost: StreamCost, opened: usize, schema: SchemaRef,
    schema_charge: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
) -> Result<OwnedStream> {
    let bound = addressable(cost.reserved(opened))?;
    let mut charge = memory.reserve(bound)?;
    let grant = sole_grant(&mut charge)?;
    let dense_unions = schema.fields().iter().any(|field| contains_dense_union(field.data_type()));
    let mut dictionaries = StreamDictionaries::new();
    let mut pages = Vec::with_capacity(cost.pages());
    for frame in frames {
        let frame_charge = grant.split_off(frame.storage)?;
        pages.extend(frame.decode(&schema, &schema_charge, dense_unions, &mut dictionaries, frame_charge, memory)?);
    }
    Ok(OwnedStream { schema, pages, _schema_reservation: schema_charge })
}

impl AdmittedFrame<'_> {
    fn decode(
        self, schema: &SchemaRef, schema_charge: &Arc<MemoryReservation>, dense_unions: bool, dictionaries: &mut StreamDictionaries,
        mut frame_charge: Arc<MemoryReservation>, memory: &Arc<MemoryBudget>,
    ) -> Result<Option<FundedBatch>> {
        let grant = sole_grant(&mut frame_charge)?;
        let (body, body_owner) = self.source.body(self.frame.body, dense_unions, grant)?;
        drop(frame_charge);
        let normalized;
        let message = if stream_batch_needs_normalization(&self.frame.message, &body)? {
            let mut metadata = self.frame.header.to_vec();
            nulls::normalize(&mut metadata, &body, schema)?;
            normalized = metadata;
            revalidate_normalized_message(self.frame.message, &normalized)?
        } else {
            self.frame.message
        };
        let Some(batch) = message.header_as_record_batch() else {
            dictionaries.admit(message, &body, body_owner.as_ref(), schema, memory)?;
            return Ok(None);
        };
        let funded = rtdb_columnar::ipc::decode_funded_record_batch(
            &body, body_owner.as_ref(), batch, Arc::clone(schema), &dictionaries.values, None, &message.version(), memory, None,
        )?;
        Ok(Some(funded.with_schema_reservation(Arc::clone(schema_charge))))
    }
}

struct StreamDictionaries {
    values: BTreeMap<i64, FundedColumn>,
}

impl StreamDictionaries {
    fn new() -> Self {
        Self { values: BTreeMap::new() }
    }

    /// Decodes the values of a dictionary message, and appends them to those before if it is a delta.
    fn admit(
        &mut self, message: rtdb_arrow_ipc::Message<'_>, body: &Buffer, body_owner: Option<&Arc<FundedAllocation>>, schema: &Schema,
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Unexpected Arrow stream message"))?;
        let incoming = rtdb_columnar::ipc::decode_funded_dictionary_values(
            body, body_owner, dictionary, schema, &self.values, &message.version(), memory, None,
        )?;
        let next = if dictionary.isDelta() { self.append(dictionary.id(), &incoming, memory)? } else { incoming };
        self.install(dictionary.id(), next);
        Ok(())
    }

    fn install(&mut self, id: i64, values: FundedColumn) {
        self.values.insert(id, values);
    }

    fn append(&self, id: i64, incoming: &FundedColumn, memory: &Arc<MemoryBudget>) -> Result<FundedColumn> {
        let current = self.values.get(&id).ok_or_else(|| invalid(ArrowError::InvalidArgumentError(
            format!("No existing dictionary for delta dictionary with id '{id}'"),
        )))?;
        rtdb_columnar::kernel::concat(&[current, incoming], memory)
    }
}

fn stream_schema_bound(schema: rtdb_arrow_ipc::Schema<'_>, header_work: usize) -> Result<usize> {
    validate_decimal_metadata(schema)?;
    let fields = stream_schema_fields_bound(schema.fields().into_iter().flatten())?;
    let metadata = stream_metadata_bound(schema.custom_metadata().into_iter().flatten())?;
    allocation_add(header_work, allocation_add(fields, metadata)?)
}

fn stream_schema_fields_bound<'a>(fields: impl Iterator<Item = rtdb_arrow_ipc::Field<'a>>) -> Result<usize> {
    fields.into_iter().try_fold(0, |bytes, field| {
        let name = field.name().map_or(0, str::len);
        let timezone = field.type_as_timestamp().and_then(|ty| ty.timezone()).map_or(0, str::len);
        let union_ids = field.type_as_union().and_then(|ty| ty.typeIds()).map_or(0, |ids| ids.len());
        let field_base = addressable(admission_step::schema_field_base_bytes(name, timezone, union_ids))?;
        let entries = stream_metadata_bound(field.custom_metadata().into_iter().flatten())?;
        let children = stream_schema_fields_bound(field.children().into_iter().flatten())?;
        allocation_add(bytes, allocation_add(field_base, allocation_add(entries, children)?)?)
    })
}

fn stream_metadata_bound<'a>(entries: impl Iterator<Item = rtdb_arrow_ipc::KeyValue<'a>>) -> Result<usize> {
    entries.into_iter().try_fold(0, |bytes, entry| {
        let entry_bytes = addressable(admission_step::stream_metadata_entry_bytes(
            entry.key().map_or(0, str::len),
            entry.value().map_or(0, str::len),
        ))?;
        allocation_add(bytes, entry_bytes)
    })
}

pub fn retained_stream_schema_bound(schema: &Schema) -> Result<usize> {
    let metadata = schema.metadata();
    // Reserve the same per-entry tree storage as stream admission, plus the retained string capacities.
    let slots = allocation_mul(metadata.len(), addressable(admission_step::stream_metadata_entry_bytes(0, 0))?)?;
    let bytes = metadata.iter().try_fold(allocation_add(256, slots)?, |bytes, (key, value)| {
        allocation_add(bytes, allocation_add(key.capacity(), value.capacity())?)
    })?;
    schema.fields().iter().try_fold(bytes, |bytes, field| allocation_add(bytes, allocation_add(64, field.size())?))
}

pub fn contains_dense_union(ty: &DataType) -> bool {
    matches!(ty, DataType::Union(_, UnionMode::Dense)) || child_types(ty).any(contains_dense_union)
}

fn framed_message_allocation_bound(header: &[u8], body: &[u8], metadata_length: usize) -> Result<usize> {
    let message = rtdb_arrow_ipc::root_as_message(header).map_err(invalid)?;
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema)?; }
    message_bound(&message, metadata_length, body.len(), row_descriptors, |start| compressed_buffer_length(body, start))
}

/// Bounds what decoding a block of a file allocates. The bytes of the block are either lent, and then paid for elsewhere, or
/// copied once by the reader (`own_block`), and this bound covers that copy.
///
/// The decoder slices the buffers of an uncompressed block out of its bytes. It copies the block at most once, to where its
/// body is aligned, and then only the buffers whose own offset is not. A block it does not copy lies as it was lent, so
/// there each buffer may need a copy. The metadata is counted sixteen times, which covers its place in each copy.
pub fn block_message_bound(
    message: &rtdb_arrow_ipc::Message<'_>, metadata_length: usize, body_length: usize, compressed_length: impl FnMut(usize) -> Result<i64>,
) -> Result<usize> {
    let Some(batch) = stream_batch_header(message).filter(|batch| batch.compression().is_none()) else {
        return message_bound(message, metadata_length, body_length, arrow_descriptors, compressed_length);
    };
    if !admission_step::message_body_fits(usize::try_from(message.bodyLength()).map_err(invalid)?, body_length) { return Err(invalid("Arrow message body is truncated")); }
    let described = record_field_bound(addressable(metadata_bound(metadata_length))?, batch, arrow_descriptors)?;
    // Unknown null counts are written into a copy of the whole block where the file has dictionaries.
    let unknown = batch.nodes().into_iter().flatten().any(|node| node.null_count() < 0);
    addressable(uncompressed_copies(batch, body_length)?.total(described, unknown))
}

/// What the copies of a block without compression take, from the place and the length of each buffer.
fn uncompressed_copies(batch: rtdb_arrow_ipc::RecordBatch<'_>, body_length: usize) -> Result<BlockCopies> {
    let mut copies = addressable(BlockCopies::of(body_length))?;
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, length, _) = decoded_buffer_span(buffer, body_length, false, |_| Err(invalid("An uncompressed Arrow buffer has no length prefix")))?;
        copies = addressable(copies.with(span.start, length))?;
    }
    Ok(copies)
}

/// How many times a read of an uncompressed page holds its bytes: as they were fetched, and as they are decoded. The descriptors
/// of its columns and its metadata come on top, and do not grow with the size of its values.
pub const PAGE_READ_COPIES: usize = 2;

fn message_bound(message: &rtdb_arrow_ipc::Message<'_>, header_length: usize, body_length: usize, field_bound: fn(usize) -> Option<usize>, compressed_length: impl FnMut(usize) -> Result<i64>) -> Result<usize> {
    let mut bound = addressable(message_base(header_length, body_length))?;
    if !admission_step::message_body_fits(usize::try_from(message.bodyLength()).map_err(invalid)?, body_length) { return Err(invalid("Arrow message body is truncated")); }
    if let Some(batch) = stream_batch_header(message) {
        bound = allocation_add(bound, codec_workspace(batch)?)?;
        bound = record_field_bound(bound, batch, field_bound)?;
        visit_decoded_buffer_lengths(batch, body_length, compressed_length, |decoded| {
            bound = allocation_add(bound, addressable(decoded_buffer_bound(decoded))?)?;
            Ok(())
        })?;
    }
    Ok(bound)
}

fn record_field_bound(mut bound: usize, batch: rtdb_arrow_ipc::RecordBatch<'_>, field_bound: fn(usize) -> Option<usize>) -> Result<usize> {
    if let Some(nodes) = batch.nodes() {
        for node in nodes { bound = allocation_add(bound, addressable(field_bound(usize::try_from(node.length()).map_err(invalid)?))?)?; }
    }
    Ok(bound)
}

/// Bounds field descriptors and validity bitmap scratch for record decoding.
/// The caller also reserves IPC buffer storage and any compression workspace.
pub fn record_batch_descriptor_bound(batch: rtdb_arrow_ipc::RecordBatch<'_>) -> Result<usize> {
    record_field_bound(0, batch, arrow_descriptors)
}

fn visit_decoded_buffer_lengths(batch: rtdb_arrow_ipc::RecordBatch<'_>, body_length: usize,
    mut compressed_length: impl FnMut(usize) -> Result<i64>, mut visit: impl FnMut(usize) -> Result<()>,
) -> Result<()> {
    let compressed = batch.compression().is_some();
    if let Some(buffers) = batch.buffers() {
        for buffer in buffers {
            let (decoded, _) = decoded_buffer_length(buffer, body_length, compressed, &mut compressed_length)?;
            visit(decoded)?;
        }
    }
    Ok(())
}

pub fn codec_workspace(batch: rtdb_arrow_ipc::RecordBatch<'_>) -> Result<usize> {
    match batch.compression() {
        None => Ok(0),
        Some(compression) => codec_workspace_bytes(compression.codec())
            .ok_or_else(|| invalid("Unknown Arrow compression codec")),
    }
}

pub fn codec_workspace_bytes(codec: rtdb_arrow_ipc::CompressionType) -> Option<usize> {
    let tag = match codec {
        rtdb_arrow_ipc::CompressionType::LZ4_FRAME => 0,
        rtdb_arrow_ipc::CompressionType::ZSTD => 1,
        _ => 2,
    };
    admission_step::codec_workspace_for_kind(tag)
}

fn decoded_buffer_length(buffer: &rtdb_arrow_ipc::Buffer, body_length: usize, compressed: bool, compressed_length: impl FnOnce(usize) -> Result<i64>) -> Result<(usize, bool)> {
    let (_, decoded, decompresses) = decoded_buffer_span(buffer, body_length, compressed, compressed_length)?;
    Ok((decoded, decompresses))
}

/// Bounds all messages retained by a decoded IPC stream, including dictionaries.
/// The encoded input has a separate lifetime and must retain its own allocation charge.
pub fn stream_allocation_bound(bytes: &[u8]) -> Result<usize> {
    stream_bound(bytes, false, row_descriptors)
}

fn stream_bound(bytes: &[u8], terminated: bool, field_bound: fn(usize) -> Option<usize>) -> Result<usize> {
    let mut bound = 8192;
    visit_stream_frames(bytes, terminated, |frame| {
        if let Some(schema) = frame.message.header_as_schema() { validate_decimal_metadata(schema)?; }
        let body = within(bytes, frame.body)?;
        let message = message_bound(&frame.message, frame.header.len(), body.len(), field_bound, |start| compressed_buffer_length(body, start))?;
        bound = allocation_add(bound, message)?;
        Ok(())
    })?;
    Ok(bound)
}

/// Bounds the footer, dictionaries and all record batches decoded from an immutable IPC file.
/// The encoded input has a separate lifetime and must retain its own allocation charge.
pub fn file_allocation_bound(bytes: &[u8]) -> Result<usize> {
    let place = footer_in(bytes).map_err(invalid)?;
    let footer_start = place.start;
    let footer = rtdb_arrow_ipc::root_as_footer(within(bytes, place.clone())?).map_err(invalid)?;
    validate_decimal_metadata(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?)?;
    let mut bound = addressable(admission_step::file_footer_bound(place.len()))?;
    for (block, _) in footer_blocks(&footer) {
        let (metadata, body) = data_block(block, footer_start as u64)?.within(footer_start)
            .ok_or_else(|| invalid("Arrow block passes its file"))?;
        let metadata = within(bytes, metadata)?;
        let message = within(metadata, block_header(metadata)?)?;
        bound = allocation_add(bound, framed_message_allocation_bound(message, within(bytes, body)?, metadata.len())?)?;
    }
    Ok(bound)
}

pub fn dictionary_count(schema: &Schema) -> Result<usize> { Ok(rtdb_columnar::ipc::schema_metrics(schema, 64)?.1) }

fn is_end_marker(bytes: &[u8]) -> bool {
    let at = |i: usize| bytes.get(i).copied().unwrap_or(0);
    read_step::is_stream_end_marker(bytes.len(), at(0), at(1), at(2), at(3), at(4), at(5), at(6), at(7))
}

/// The one message that fills `bytes`.
fn sole_frame(bytes: &[u8]) -> Result<StreamFrame<'_>> {
    let mut position = 0;
    let frame = stream_message(bytes, &mut position)?.ok_or_else(|| invalid("Arrow stream ended before its last frame"))?;
    if position != bytes.len() { return Err(invalid("Arrow stream frame contains trailing bytes")); }
    Ok(frame)
}

impl OwnedStream {
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read(bytes: &[u8], memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Borrowed(bytes), memory)
    }

    /// Requires a complete IPC stream whose input bytes own their allocation charge.
    pub fn read_bytes(bytes: Bytes, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Bytes(&bytes), memory)
    }

    /// The input must end with an IPC end marker.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer(bytes: Buffer, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous(StreamSource::Buffer(&bytes), memory)
    }

    fn read_contiguous(source: StreamSource<'_>, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let mut admission = StreamAdmission::new(memory);
        visit_stream_frames(source.bytes(), true, |frame| admission.push(source, frame))?;
        admission.decode(memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// The input must end with an IPC end marker. Its allocation belongs to the caller.
    pub fn read_with_schema(bytes: &[u8], schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Borrowed(bytes), schema, memory)
    }

    /// Reads a schema-less IPC stream (`[DictionaryBatch*][RecordBatch*][EOS]`) against a pre-resolved `schema`.
    /// Decoded arrays can retain the input allocation, so carry its existing charge in the buffer owner.
    pub fn read_buffer_with_schema(bytes: Buffer, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::read_contiguous_with_schema(StreamSource::Buffer(&bytes), schema, memory)
    }

    fn read_contiguous_with_schema(source: StreamSource<'_>, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = decoded_schema::adapt(&schema)?;
        let mut admission = StreamAdmission::new_with_schema(memory, &schema);
        visit_stream_frames(source.bytes(), true, |frame| {
            let kind = frame.message.header_type();
            if !read_step::schemaless_frame_allowed(
                kind == rtdb_arrow_ipc::MessageHeader::RecordBatch,
                kind == rtdb_arrow_ipc::MessageHeader::DictionaryBatch,
            ) {
                return Err(invalid("Schema-less Arrow stream requires RecordBatch or DictionaryBatch messages"));
            }
            admission.push(source, frame)
        })?;
        admission.decode_with_schema(schema, memory)
    }

    /// Reads a complete IPC stream with each message held in a separate funded buffer.
    pub fn read_frames(frames: &[Buffer], memory: &Arc<MemoryBudget>) -> Result<Self> {
        let (end, frames) = frames.split_last().ok_or_else(|| invalid("Arrow stream has no end marker"))?;
        if !is_end_marker(end) { return Err(invalid("Arrow stream has no end marker")); }
        let mut admission = StreamAdmission::new(memory);
        for frame in frames { admission.push(StreamSource::Buffer(frame), sole_frame(frame)?)?; }
        admission.decode(memory)
    }
}
