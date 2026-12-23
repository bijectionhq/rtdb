//! Arrow IPC layout inspection, memory admission bounds, and stream admission.

use std::collections::BTreeMap;
use std::io::{BufRead, Read, Seek, SeekFrom};
use std::num::TryFromIntError;
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{FundedBatch, FundedColumn};
use rtdb_value::error::Result;

use crate::arrow_tail::footer_in;
use crate::field::{self, Misfit};
use crate::file_block::FileBlock;

use super::{
    decoded_schema, funded::sole_grant, invalid, nulls, read_error, within,
    read::{
        OwnedStream, StreamSource, block_header, decode_schema_message, file_block, read_footer_place, revalidate_normalized_message,
        slice_message_prefix, stream_batch_header, stream_batch_needs_normalization, validate_decimal_metadata,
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
        allocation_add(allocation_add(allocation_mul(self.footer_encoded_bytes, 16)?, 65_536)?, self.dictionary_decoding_bound)
    }

    /// Reserve this bound while retaining every decoded batch, dictionary and schema from a file of metadata. The nodes that
    /// its reader builds from the pages are counted as eight times their encoded bytes.
    pub fn full_allocation_bound(&self) -> Result<usize> {
        self.page_decoding_bounds.iter().zip(&self.page_encoded_bytes).try_fold(self.opening_allocation_bound()?, |bytes, (page, encoded)| {
            allocation_add(allocation_add(bytes, *page)?, allocation_mul(*encoded, 8)?)
        })
    }
}

pub fn inspect_file<R: Read + Seek + ?Sized>(reader: &mut R) -> Result<FileLayout> {
    inspect_file_reserved(reader, |_| Ok(()))
}

/// Acquires a caller-owned guard before each footer or message allocation and retains it while those bytes are inspected.
pub fn inspect_file_reserved<R: Read + Seek + ?Sized, G>(reader: &mut R, mut reserve: impl FnMut(usize) -> Result<G>) -> Result<FileLayout> {
    let Range { start: footer_start, end } = read_footer_place(reader)?;
    let footer_length = usize::try_from(end - footer_start).map_err(invalid)?;
    let _footer = reserve(footer_length.checked_mul(2).and_then(|size| size.checked_add(65_536)).ok_or_else(|| invalid("Arrow inspection allocation overflow"))?)?;
    reader.seek(SeekFrom::Start(footer_start)).map_err(read_error)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(footer_length).map_err(invalid)?;
    bytes.resize(footer_length, 0);
    reader.read_exact(&mut bytes).map_err(read_error)?;
    let footer = arrow_ipc::root_as_footer(&bytes).map_err(invalid)?;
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
        let message = arrow_ipc::root_as_message(within(&metadata, header.clone())?).map_err(invalid)?;
        layout.add_block(reader, extent, header.end, dictionary, &message)?;
    }
    Ok(layout)
}

pub(super) fn footer_blocks<'a>(footer: &arrow_ipc::Footer<'a>) -> impl Iterator<Item = (&'a arrow_ipc::Block, bool)> {
    footer.dictionaries().into_iter().flatten().map(|block| (block, true))
        .chain(footer.recordBatches().into_iter().flatten().map(|block| (block, false)))
}

pub(super) fn data_block(block: &arrow_ipc::Block, footer_start: u64) -> Result<FileBlock> {
    file_block(block, 0..footer_start).map_err(invalid)
}

impl FileLayout {
    pub(super) fn empty(footer_length: usize) -> Self {
        Self { footer_encoded_bytes: footer_length + 10, dictionary_encoded_bytes: 0, page_encoded_bytes: Vec::new(),
            dictionary_decoding_bound: 0, page_decoding_bounds: Vec::new(), uncompressed: true }
    }

    pub(super) fn add_block(
        &mut self, reader: &mut (impl Read + Seek + ?Sized), extent: FileBlock, header_end: usize,
        dictionary: bool, message: &arrow_ipc::Message<'_>,
    ) -> Result<()> {
        let metadata_length = usize::try_from(extent.metadata_length()).map_err(invalid)?;
        let body_length = usize::try_from(extent.body_length()).map_err(invalid)?;
        if header_end > metadata_length { return Err(invalid("Arrow block header exceeds its metadata")); }
        if dictionary != message.header_as_dictionary_batch().is_some() { return Err(invalid("Arrow block type differs from its footer inventory")); }
        if usize::try_from(message.bodyLength()).map_err(invalid)? != body_length { return Err(invalid("Arrow block and message body lengths differ")); }
        let body_start = extent.metadata().end;
        let bound = block_message_bound(message, metadata_length, body_length, |start| {
            reader.seek(SeekFrom::Start(body_start.checked_add(start as u64).ok_or_else(|| invalid("Arrow buffer offset overflow"))?)).map_err(read_error)?;
            let mut bytes = [0; 8]; reader.read_exact(&mut bytes).map_err(read_error)?;
            Ok(i64::from_le_bytes(bytes))
        })?;
        let block_size = allocation_add(metadata_length, body_length)?;
        if let Some(batch) = message.header_as_record_batch() {
            self.uncompressed &= batch.compression().is_none();
            self.page_encoded_bytes.push(block_size);
            self.page_decoding_bounds.push(bound);
        } else if let Some(dictionary) = message.header_as_dictionary_batch() {
            self.uncompressed &= dictionary.data().ok_or_else(|| invalid("Arrow dictionary has no batch"))?.compression().is_none();
            self.dictionary_encoded_bytes = allocation_add(self.dictionary_encoded_bytes, block_size)?;
            self.dictionary_decoding_bound = allocation_add(self.dictionary_decoding_bound, bound)?;
        } else { return Err(invalid("Arrow data block has no record batch")); }
        Ok(())
    }
}

struct AdmittedFrame<'a> {
    source: StreamSource<'a>,
    frame: StreamFrame<'a>,
    storage: usize,
}

pub(super) struct StreamAdmission<'a> {
    frames: Result<(Vec<AdmittedFrame<'a>>, Arc<MemoryReservation>)>,
    storage: usize,
    scratch: usize,
    pages: usize,
    dictionaries: usize,
    bufferless_fields: Option<usize>,
}

impl<'a> StreamAdmission<'a> {
    pub(super) fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { frames: memory.reserve(0).map(|grant| (Vec::new(), grant)), storage: 0, scratch: 0,
            pages: 0, dictionaries: 0, bufferless_fields: None }
    }

    pub(super) fn new_with_schema(memory: &Arc<MemoryBudget>, schema: &Schema) -> Self {
        let bufferless_fields = schema.fields().iter()
            .all(|field| matches!(field.data_type(), DataType::Null))
            .then_some(schema.fields().len());
        Self { frames: memory.reserve(0).map(|grant| (Vec::new(), grant)), storage: 0, scratch: 0,
            pages: 0, dictionaries: 0, bufferless_fields }
    }

    pub(super) fn push(&mut self, source: StreamSource<'a>, frame: StreamFrame<'a>) -> Result<()> {
        let body = within(source.bytes(), frame.body.clone())?;
        let message = &frame.message;
        let header_work = allocation_add(8192, allocation_mul(frame.header.len(), 16)?)?;
        let mut storage = 8192;
        let mut scratch = header_work;
        if let Some(schema) = message.header_as_schema() {
            // This bound covers translation and the retained schema. Release the
            // translation portion before admitting record and dictionary buffers.
            storage = stream_schema_bound(schema, header_work)?;
            self.bufferless_fields = schema.fields().and_then(|fields| {
                fields.iter().all(|field| field.type_type() == arrow_ipc::Type::Null && field.dictionary().is_none())
                    .then_some(fields.len())
            });
            scratch = 0;
        }
        if let Some(batch) = stream_batch_header(message) {
            let workspace = codec_workspace(batch)?;
            let descriptors = match self.bufferless_fields {
                Some(fields) if message.header_type() == arrow_ipc::MessageHeader::RecordBatch
                    && body.is_empty() && batch.compression().is_none()
                    && batch.buffers().is_some_and(|buffers| buffers.is_empty())
                    && batch.nodes().is_some_and(|nodes| nodes.len() == fields) =>
                {
                    // Null arrays have no validity bitmap. Only their field descriptors are allocated.
                    allocation_mul(fields, arrow_descriptors(0)?)?
                }
                _ => record_batch_descriptor_bound(batch)?,
            };
            storage = allocation_add(storage, descriptors)?;
            scratch = allocation_add(scratch, allocation_add(storage, workspace)?)?;
            visit_decoded_buffer_lengths(batch, body.len(), |start| compressed_buffer_length(body, start), |decoded| {
                storage = allocation_add(storage, allocation_add(decoded, 512)?)?;
                scratch = allocation_add(scratch, allocation_add(allocation_mul(decoded, 3)?, 256)?)?;
                Ok(())
            })?;
        }
        if source.needs_copy(body, true) {
            storage = allocation_add(storage, allocation_add(body.len(), 256)?)?;
        }
        self.storage = allocation_add(self.storage, storage)?;
        self.scratch = self.scratch.max(scratch);
        self.pages = allocation_add(self.pages, usize::from(message.header_type() == arrow_ipc::MessageHeader::RecordBatch))?;
        self.dictionaries = allocation_add(self.dictionaries, usize::from(message.header_type() == arrow_ipc::MessageHeader::DictionaryBatch))?;
        if let Ok((frames, grant)) = &mut self.frames {
            match cache_stream_frame(frames, grant) {
                Ok(()) => frames.push(AdmittedFrame { source, frame, storage }),
                // A late malformed frame takes precedence over cache admission.
                Err(error) => self.frames = Err(error),
            }
        }
        Ok(())
    }

    pub(super) fn decode(self, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let inventory = allocation_mul(self.dictionaries, 256)?;
        let (frames, _frame_charge) = self.frames?;
        let mut frames = frames.into_iter();
        let first = frames.next().ok_or_else(|| invalid("Arrow stream has no schema"))?;
        if !first.frame.body.is_empty() { return Err(invalid("Arrow schema has a body")); }
        let mut schema_charge = memory.reserve(first.storage)?;
        let schema = decoded_schema::adapt(&Arc::new(decode_schema_message(first.frame.message)?))?;
        sole_grant(&mut schema_charge)?.shrink_to(retained_stream_schema_bound(&schema)?)?;
        let body_storage = self.storage - first.storage;
        let bound = allocation_add(allocation_add(body_storage, self.scratch)?, inventory)?;
        let mut charge = memory.reserve(bound)?;
        let grant = sole_grant(&mut charge)?;
        let dense_unions = schema.fields().iter().any(|field| contains_dense_union(field.data_type()));
        let mut dictionaries = StreamDictionaries::new();
        let mut pages = Vec::with_capacity(self.pages);
        for frame in frames {
            let frame_charge = grant.split_off(frame.storage)?;
            if let Some(page) = frame.decode(&schema, &schema_charge, dense_unions, &mut dictionaries, frame_charge, memory)? {
                pages.push(page);
            }
        }
        Ok(OwnedStream { schema, pages, _schema_reservation: schema_charge })
    }

    pub(super) fn decode_with_schema(self, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let inventory = allocation_mul(self.dictionaries, 256)?;
        let (frames, _frame_charge) = self.frames?;
        let schema_charge = memory.reserve(retained_stream_schema_bound(&schema)?)?;
        let bound = allocation_add(allocation_add(self.storage, self.scratch)?, inventory)?;
        let mut charge = memory.reserve(bound)?;
        let grant = sole_grant(&mut charge)?;
        let dense_unions = schema.fields().iter().any(|field| contains_dense_union(field.data_type()));
        let mut dictionaries = StreamDictionaries::new();
        let mut pages = Vec::with_capacity(self.pages);
        for frame in frames {
            let frame_charge = grant.split_off(frame.storage)?;
            if let Some(page) = frame.decode(&schema, &schema_charge, dense_unions, &mut dictionaries, frame_charge, memory)? {
                pages.push(page);
            }
        }
        Ok(OwnedStream { schema, pages, _schema_reservation: schema_charge })
    }
}

fn cache_stream_frame(frames: &mut Vec<AdmittedFrame<'_>>, grant: &mut Arc<MemoryReservation>) -> Result<()> {
    if frames.len() != frames.capacity() { return Ok(()); }
    let capacity = allocation_mul(frames.capacity(), 2)?.max(8);
    let grant = sole_grant(grant)?;
    let bytes = allocation_mul(capacity, std::mem::size_of::<AdmittedFrame<'_>>())?;
    grant.grow_to(allocation_add(grant.bytes(), bytes)?)?;
    frames.try_reserve_exact(capacity - frames.len()).map_err(invalid)?;
    grant.shrink_to(bytes)
}

impl AdmittedFrame<'_> {
    fn decode(
        self,
        schema: &SchemaRef,
        schema_charge: &Arc<MemoryReservation>,
        dense_unions: bool,
        dictionaries: &mut StreamDictionaries,
        mut frame_charge: Arc<MemoryReservation>,
        memory: &Arc<MemoryBudget>,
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
        if let Some(batch) = message.header_as_record_batch() {
            let funded = rtdb_columnar::ipc::decode_funded_record_batch(
                &body,
                body_owner.as_ref(),
                batch,
                Arc::clone(schema),
                &dictionaries.values,
                None,
                &message.version(),
                memory,
                None,
            )?;
            return Ok(Some(funded.with_schema_reservation(Arc::clone(schema_charge))));
        }
        let dictionary = message.header_as_dictionary_batch().ok_or_else(|| invalid("Unexpected Arrow stream message"))?;
        let incoming = rtdb_columnar::ipc::decode_funded_dictionary_values(
            &body,
            body_owner.as_ref(),
            dictionary,
            schema.as_ref(),
            &dictionaries.values,
            &message.version(),
            memory,
            None,
        )?;
        let next = if dictionary.isDelta() {
            dictionaries.append(dictionary.id(), &incoming, memory)?
        } else {
            incoming
        };
        dictionaries.install(dictionary.id(), next);
        Ok(None)
    }
}

struct StreamDictionaries {
    values: BTreeMap<i64, FundedColumn>,
}

impl StreamDictionaries {
    fn new() -> Self {
        Self { values: BTreeMap::new() }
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

fn stream_schema_bound(schema: arrow_ipc::Schema<'_>, header_work: usize) -> Result<usize> {
    validate_decimal_metadata(schema)?;
    let fields = stream_schema_fields_bound(schema.fields().into_iter().flatten())?;
    let metadata = stream_metadata_bound(schema.custom_metadata().into_iter().flatten())?;
    allocation_add(header_work, allocation_add(fields, metadata)?)
}

fn stream_schema_fields_bound<'a>(fields: impl Iterator<Item = arrow_ipc::Field<'a>>) -> Result<usize> {
    fields.into_iter().try_fold(0, |bytes, field| {
        let name = field.name().map_or(0, str::len);
        let timezone = field.type_as_timestamp().and_then(|ty| ty.timezone()).map_or(0, str::len);
        let union_ids = field.type_as_union().and_then(|ty| ty.typeIds()).map_or(0, |ids| ids.len());
        let strings = allocation_mul(allocation_add(name, timezone)?, 8)?;
        let entries = stream_metadata_bound(field.custom_metadata().into_iter().flatten())?;
        let children = stream_schema_fields_bound(field.children().into_iter().flatten())?;
        let field = allocation_add(2048, allocation_add(allocation_mul(union_ids, 16)?, strings)?)?;
        allocation_add(bytes, allocation_add(field, allocation_add(entries, children)?)?)
    })
}

fn stream_metadata_bound<'a>(entries: impl Iterator<Item = arrow_ipc::KeyValue<'a>>) -> Result<usize> {
    entries.into_iter().try_fold(0, |bytes, entry| {
        let length = allocation_add(entry.key().map_or(0, str::len), entry.value().map_or(0, str::len))?;
        allocation_add(bytes, allocation_add(512, allocation_mul(length, 8)?)?)
    })
}

pub(super) fn retained_stream_schema_bound(schema: &Schema) -> Result<usize> {
    let metadata = schema.metadata();
    let slots = allocation_mul(metadata.capacity(), 64)?;
    let bytes = metadata.iter().try_fold(allocation_add(256, slots)?, |bytes, (key, value)| {
        allocation_add(bytes, allocation_add(key.capacity(), value.capacity())?)
    })?;
    schema.fields().iter().try_fold(bytes, |bytes, field| allocation_add(bytes, allocation_add(64, field.size())?))
}

pub(super) fn contains_dense_union(ty: &DataType) -> bool {
    match ty {
        DataType::Union(_, UnionMode::Dense) => true,
        DataType::Union(legs, UnionMode::Sparse) => legs.iter().any(|(_, field)| contains_dense_union(field.data_type())),
        DataType::Struct(fields) => fields.iter().any(|field| contains_dense_union(field.data_type())),
        DataType::List(field) | DataType::LargeList(field) | DataType::ListView(field)
        | DataType::LargeListView(field) | DataType::FixedSizeList(field, _)
        | DataType::Map(field, _) | DataType::RunEndEncoded(_, field) => contains_dense_union(field.data_type()),
        DataType::Dictionary(_, value) => contains_dense_union(value),
        _ => false,
    }
}

fn row_descriptors(rows: usize) -> Result<usize> { allocation_mul(allocation_add(rows, 1)?, 4096) }

pub(super) fn arrow_descriptors(rows: usize) -> Result<usize> {
    allocation_add(4096, allocation_mul(rows.div_ceil(8), 4)?)
}

fn framed_message_allocation_bound(header: &[u8], body: &[u8], metadata_length: usize) -> Result<usize> {
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema)?; }
    message_bound(&message, metadata_length, body.len(), row_descriptors, |start| compressed_buffer_length(body, start))
}

/// Bounds what decoding a block of a file allocates. The bytes of the block are either lent, and then paid for elsewhere, or
/// copied once by the reader (`own_block`), and this bound covers that copy.
///
/// The decoder slices the buffers of an uncompressed block out of its bytes. It copies the block at most once, to where its
/// body is aligned, and then only the buffers whose own offset is not. A block it does not copy lies as it was lent, so
/// there each buffer may need a copy. The metadata is counted sixteen times, which covers its place in each copy.
pub(super) fn block_message_bound(
    message: &arrow_ipc::Message<'_>, metadata_length: usize, body_length: usize, compressed_length: impl FnMut(usize) -> Result<i64>,
) -> Result<usize> {
    let Some(batch) = stream_batch_header(message).filter(|batch| batch.compression().is_none()) else {
        return message_bound(message, metadata_length, body_length, arrow_descriptors, compressed_length);
    };
    if usize::try_from(message.bodyLength()).map_err(invalid)? > body_length { return Err(invalid("Arrow message body is truncated")); }
    let described = record_field_bound(allocation_add(8192, allocation_mul(metadata_length, 16)?)?, batch, arrow_descriptors)?;
    let block = allocation_add(buffer_allocation(body_length)?, 2 * BLOCK_ALIGNMENT)?;
    let (mut misplaced, mut lent) = (0, 0);
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, length, _) = decoded_buffer_span(buffer, body_length, false, |_| Err(invalid("An uncompressed Arrow buffer has no length prefix")))?;
        let copy = buffer_allocation(length)?;
        lent = allocation_add(lent, copy)?;
        if span.start % WIDEST_VALUE != 0 { misplaced = allocation_add(misplaced, copy)?; }
    }
    let copied = allocation_add(block, misplaced)?.max(lent);
    // Unknown null counts are written into a copy of the whole block where the file has dictionaries.
    let unknown = batch.nodes().is_some_and(|nodes| nodes.iter().any(|node| node.null_count() < 0));
    allocation_add(allocation_add(described, copied)?, if unknown { block } else { 0 })
}

/// How many times a read of an uncompressed page holds its bytes: as they were fetched, and as they are decoded. The descriptors
/// of its columns and its metadata come on top, and do not grow with the size of its values.
pub const PAGE_READ_COPIES: usize = 2;

/// What an Arrow buffer of `length` bytes allocates.
fn buffer_allocation(length: usize) -> Result<usize> { Ok(allocation_add(length, 63)? & !63) }

/// Where the body of a copied block starts.
pub(super) const BLOCK_ALIGNMENT: usize = 64;

/// The widest alignment of a value that Arrow reads in place.
const WIDEST_VALUE: usize = std::mem::align_of::<u128>();

fn message_bound(message: &arrow_ipc::Message<'_>, header_length: usize, body_length: usize, field_bound: fn(usize) -> Result<usize>, compressed_length: impl FnMut(usize) -> Result<i64>) -> Result<usize> {
    let mut bound = allocation_add(8192, allocation_add(allocation_mul(header_length, 16)?, allocation_mul(body_length, 4)?)?)?;
    if usize::try_from(message.bodyLength()).map_err(invalid)? > body_length { return Err(invalid("Arrow message body is truncated")); }
    if let Some(batch) = stream_batch_header(message) {
        bound = allocation_add(bound, codec_workspace(batch)?)?;
        bound = record_field_bound(bound, batch, field_bound)?;
        visit_decoded_buffer_lengths(batch, body_length, compressed_length, |decoded| {
            bound = allocation_add(bound, decoded_buffer_bound(decoded)?)?;
            Ok(())
        })?;
    }
    Ok(bound)
}

fn record_field_bound(mut bound: usize, batch: arrow_ipc::RecordBatch<'_>, field_bound: fn(usize) -> Result<usize>) -> Result<usize> {
    if let Some(nodes) = batch.nodes() {
        for node in nodes { bound = allocation_add(bound, field_bound(usize::try_from(node.length()).map_err(invalid)?)?)?; }
    }
    Ok(bound)
}

/// Bounds field descriptors and validity bitmap scratch for record decoding.
/// The caller also reserves IPC buffer storage and any compression workspace.
pub(super) fn record_batch_descriptor_bound(batch: arrow_ipc::RecordBatch<'_>) -> Result<usize> {
    record_field_bound(0, batch, arrow_descriptors)
}

fn visit_decoded_buffer_lengths(batch: arrow_ipc::RecordBatch<'_>, body_length: usize,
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

pub(super) fn codec_workspace(batch: arrow_ipc::RecordBatch<'_>) -> Result<usize> {
    match batch.compression() {
        None => Ok(0),
        Some(compression) => codec_workspace_bytes(compression.codec())
            .ok_or_else(|| invalid("Unknown Arrow compression codec")),
    }
}

pub(super) fn codec_workspace_bytes(codec: arrow_ipc::CompressionType) -> Option<usize> {
    match codec {
        arrow_ipc::CompressionType::LZ4_FRAME => Some(64 << 20),
        arrow_ipc::CompressionType::ZSTD => Some(1 << 20),
        _ => None,
    }
}

pub(super) fn compressed_buffer_length(body: &[u8], start: usize) -> Result<i64> {
    let prefix: [u8; 8] = body.get(start..allocation_add(start, 8)?).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))?.try_into().map_err(invalid)?;
    Ok(i64::from_le_bytes(prefix))
}

fn decoded_buffer_length(buffer: &arrow_ipc::Buffer, body_length: usize, compressed: bool, compressed_length: impl FnOnce(usize) -> Result<i64>) -> Result<(usize, bool)> {
    let (_, decoded, decompresses) = decoded_buffer_span(buffer, body_length, compressed, compressed_length)?;
    Ok((decoded, decompresses))
}

pub(super) fn decoded_buffer_span(
    buffer: &arrow_ipc::Buffer, body_length: usize, compressed: bool,
    compressed_length: impl FnOnce(usize) -> Result<i64>,
) -> Result<(Range<usize>, usize, bool)> {
    checked_buffer_layout(buffer, body_length, compressed, compressed_length).map_err(|error| match error {
        BufferLayoutError::Integer(error) => invalid(error),
        BufferLayoutError::ExtentOverflow => invalid("Arrow allocation exceeds addressable memory"),
        BufferLayoutError::OutsideBody => invalid("Arrow buffer exceeds its message body"),
        BufferLayoutError::MissingPrefix => invalid("Compressed Arrow buffer has no length"),
        BufferLayoutError::Read(error) => error,
    })
}

pub(super) enum BufferLayoutError<E> {
    Integer(TryFromIntError),
    ExtentOverflow,
    OutsideBody,
    MissingPrefix,
    Read(E),
}

pub(super) fn checked_buffer_layout<E>(
    buffer: &arrow_ipc::Buffer,
    body_length: usize,
    compressed: bool,
    compressed_length: impl FnOnce(usize) -> std::result::Result<i64, E>,
) -> std::result::Result<(Range<usize>, usize, bool), BufferLayoutError<E>> {
    let start = usize::try_from(buffer.offset()).map_err(BufferLayoutError::Integer)?;
    let length = usize::try_from(buffer.length()).map_err(BufferLayoutError::Integer)?;
    let span = field::span(start, length, body_length).map_err(|misfit| match misfit {
        Misfit::Overflow => BufferLayoutError::ExtentOverflow,
        Misfit::Outside => BufferLayoutError::OutsideBody,
    })?;
    if !compressed || length == 0 { return Ok((span, length, false)); }
    if length < 8 { return Err(BufferLayoutError::MissingPrefix); }
    let decoded = compressed_length(start).map_err(BufferLayoutError::Read)?;
    if decoded == -1 {
        Ok((span, length - 8, false))
    } else {
        Ok((span, usize::try_from(decoded).map_err(BufferLayoutError::Integer)?, decoded > 0))
    }
}

/// Bounds one buffer that a projection keeps. One that is not decompressed is lent by the body or copied once to an aligned place.
pub(super) fn kept_buffer_bound(length: usize, decompresses: bool) -> Result<usize> {
    allocation_add(if decompresses { allocation_mul(length, 4)? } else { buffer_allocation(length)? }, 512)
}

fn decoded_buffer_bound(length: usize) -> Result<usize> { allocation_add(allocation_mul(length, 4)?, 512) }

pub(super) fn validate_lz4_lengths(message: &arrow_ipc::Message<'_>, body: &[u8]) -> Result<()> {
    let Some(batch) = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|batch| batch.data())) else { return Ok(()); };
    validate_lz4_batch(batch, body)
}

pub(super) fn validate_lz4_batch(batch: arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<()> {
    if !batch.compression().is_some_and(|compression| compression.codec() == arrow_ipc::CompressionType::LZ4_FRAME) { return Ok(()); }
    if let Some(buffers) = batch.buffers() {
        for buffer in buffers {
            let (span, expected, decompresses) = decoded_buffer_span(buffer, body.len(), true, |start| {
                compressed_buffer_length(body, start)
            })?;
            if decompresses { validate_lz4_frame(within(body, span.start + 8..span.end)?, expected)?; }
        }
    }
    Ok(())
}

pub(super) fn validate_lz4_frame(bytes: &[u8], expected: usize) -> Result<()> {
    check_lz4_frame(bytes, expected).map_err(|error| match error {
        Lz4FrameError::Read(error) => invalid(error),
        Lz4FrameError::ExtentOverflow => invalid("Arrow allocation exceeds addressable memory"),
        Lz4FrameError::Oversize => invalid("LZ4 data exceeds its declared Arrow buffer length"),
        Lz4FrameError::Short => invalid("LZ4 data differs from its declared Arrow buffer length"),
    })
}

pub(super) enum Lz4FrameError {
    Read(std::io::Error),
    ExtentOverflow,
    Oversize,
    Short,
}

pub(super) fn check_lz4_frame(bytes: &[u8], expected: usize) -> std::result::Result<(), Lz4FrameError> {
    let mut decoder = lz4_flex::frame::FrameDecoder::new(bytes);
    let mut decoded = 0usize;
    loop {
        let block = decoder.fill_buf().map_err(Lz4FrameError::Read)?.len();
        if block == 0 { break; }
        decoded = decoded.checked_add(block).ok_or(Lz4FrameError::ExtentOverflow)?;
        if decoded > expected { return Err(Lz4FrameError::Oversize); }
        decoder.consume(block);
    }
    if decoded != expected { return Err(Lz4FrameError::Short); }
    Ok(())
}

/// Bounds all messages retained by a decoded IPC stream, including dictionaries.
/// The encoded input has a separate lifetime and must retain its own allocation charge.
pub fn stream_allocation_bound(bytes: &[u8]) -> Result<usize> {
    stream_bound(bytes, false, row_descriptors)
}

fn stream_bound(bytes: &[u8], terminated: bool, field_bound: fn(usize) -> Result<usize>) -> Result<usize> {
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

pub(super) fn visit_stream_frames<'a>(bytes: &'a [u8], terminated: bool, mut visit: impl FnMut(StreamFrame<'a>) -> Result<()>) -> Result<()> {
    let mut position = 0;
    while position < bytes.len() {
        let Some(frame) = stream_message(bytes, &mut position)? else {
            if terminated && position != bytes.len() { return Err(invalid("Bytes follow IPC stream end marker")); }
            return Ok(());
        };
        visit(frame)?;
    }
    if terminated { Err(invalid("IPC stream has no end marker")) } else { Ok(()) }
}

pub(super) struct StreamFrame<'a> {
    pub(super) header: &'a [u8],
    pub(super) message: arrow_ipc::Message<'a>,
    pub(super) body: Range<usize>,
}

pub(super) fn stream_message<'a>(bytes: &'a [u8], position: &mut usize) -> Result<Option<StreamFrame<'a>>> {
    let length = slice_message_prefix(bytes, position)?.metadata_length;
    if length == 0 { return Ok(None); }
    let end = allocation_add(*position, usize::try_from(length).map_err(invalid)?)?;
    let header = bytes.get(*position..end).ok_or_else(|| invalid("Arrow stream metadata is truncated"))?;
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    let body_end = allocation_add(end, usize::try_from(message.bodyLength()).map_err(invalid)?)?;
    if body_end > bytes.len() { return Err(invalid("Arrow stream body is truncated")); }
    *position = body_end;
    Ok(Some(StreamFrame { header, message, body: end..body_end }))
}

/// Bounds the footer, dictionaries and all record batches decoded from an immutable IPC file.
/// The encoded input has a separate lifetime and must retain its own allocation charge.
pub fn file_allocation_bound(bytes: &[u8]) -> Result<usize> {
    let place = footer_in(bytes).map_err(invalid)?;
    let footer_start = place.start;
    let footer = arrow_ipc::root_as_footer(within(bytes, place.clone())?).map_err(invalid)?;
    validate_decimal_metadata(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?)?;
    let mut bound = allocation_add(allocation_mul(place.len(), 64)?, 65_536)?;
    for (block, _) in footer_blocks(&footer) {
        let (metadata, body) = data_block(block, footer_start as u64)?.within(footer_start)
            .ok_or_else(|| invalid("Arrow block passes its file"))?;
        let metadata = within(bytes, metadata)?;
        let message = within(metadata, block_header(metadata)?)?;
        bound = allocation_add(bound, framed_message_allocation_bound(message, within(bytes, body)?, metadata.len())?)?;
    }
    Ok(bound)
}

pub(super) fn allocation_add(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }
pub(super) fn allocation_mul(left: usize, right: usize) -> Result<usize> { left.checked_mul(right).ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }

pub(super) fn dictionary_count(schema: &Schema) -> Result<usize> { Ok(rtdb_columnar::ipc::schema_metrics(schema, 64)?.1) }
