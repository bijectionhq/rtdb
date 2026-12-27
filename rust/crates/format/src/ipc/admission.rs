//! Arrow IPC layout inspection, memory admission bounds, and stream admission.

use std::collections::BTreeMap;
use std::io::{BufRead, Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, UnionMode};
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_columnar::{FundedBatch, FundedColumn, ipc::message_place::{body_place, metadata_place}};
use rtdb_value::error::Result;

use crate::arrow_tail::footer_in;
use crate::file_block::FileBlock;

use super::{
    admission_step,
    allocation::{
        BlockCopies, FrameCost, StreamCost, arrow_descriptors, decoded_buffer_bound, full_bound, message_base, metadata_bound,
        opening_bound, row_descriptors,
    },
    buffer_layout::{LayoutFault, content, decoded_after, placed, prefixed}, decoded_schema, funded::sole_grant, invalid, nulls, read_error, within,
    read::{
        OwnedStream, StreamSource, block_header, decode_schema_message, file_block, read_footer_place, revalidate_normalized_message,
        message_fault, stream_batch_header, stream_batch_needs_normalization, validate_decimal_metadata,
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

pub(super) fn footer_blocks<'a>(footer: &rtdb_arrow_ipc::Footer<'a>) -> impl Iterator<Item = (&'a rtdb_arrow_ipc::Block, bool)> {
    footer.dictionaries().into_iter().flatten().map(|block| (block, true))
        .chain(footer.recordBatches().into_iter().flatten().map(|block| (block, false)))
}

pub(super) fn data_block(block: &rtdb_arrow_ipc::Block, footer_start: u64) -> Result<FileBlock> {
    file_block(block, 0..footer_start).map_err(invalid)
}

impl FileLayout {
    pub(super) fn empty(footer_length: usize) -> Self {
        Self { footer_encoded_bytes: admission_step::footer_encoded_bytes(footer_length), dictionary_encoded_bytes: 0, page_encoded_bytes: Vec::new(),
            dictionary_decoding_bound: 0, page_decoding_bounds: Vec::new(), uncompressed: true }
    }

    pub(super) fn add_block(
        &mut self, reader: &mut (impl Read + Seek + ?Sized), extent: FileBlock, header_end: usize,
        dictionary: bool, message: &rtdb_arrow_ipc::Message<'_>,
    ) -> Result<()> {
        let metadata_length = usize::try_from(extent.metadata_length()).map_err(invalid)?;
        let body_length = usize::try_from(extent.body_length()).map_err(invalid)?;
        if !admission_step::block_header_fits(header_end, metadata_length) { return Err(invalid("Arrow block header exceeds its metadata")); }
        if !admission_step::block_kind_matches(dictionary, message.header_as_dictionary_batch().is_some()) { return Err(invalid("Arrow block type differs from its footer inventory")); }
        if !admission_step::block_body_length_matches(usize::try_from(message.bodyLength()).map_err(invalid)?, body_length) { return Err(invalid("Arrow block and message body lengths differ")); }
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
    frames: Result<PaidVec<AdmittedFrame<'a>>>,
    cost: StreamCost,
    bufferless_fields: Option<usize>,
}

impl<'a> StreamAdmission<'a> {
    pub(super) fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { frames: Ok(PaidVec::new(memory)), cost: StreamCost::none(), bufferless_fields: None }
    }

    pub(super) fn new_with_schema(memory: &Arc<MemoryBudget>, schema: &Schema) -> Self {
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
        let descriptors = match self.bufferless_fields {
            Some(fields) if admission_step::null_batch_fast_path(
                message.header_type() == rtdb_arrow_ipc::MessageHeader::RecordBatch,
                body.is_empty(),
                batch.compression().is_none(),
                batch.buffers().is_some_and(|buffers| buffers.is_empty()),
                batch.nodes().is_some_and(|nodes| nodes.len() == fields),
            ) => allocation_mul(fields, addressable(arrow_descriptors(0))?)?,
            _ => record_batch_descriptor_bound(batch)?,
        };
        cost = addressable(cost.batch(descriptors, workspace))?;
        visit_decoded_buffer_lengths(batch, body.len(), |start| compressed_buffer_length(body, start), |decoded| {
            cost = addressable(cost.buffer(decoded))?;
            Ok(())
        })?;
        Ok(cost)
    }

    pub(super) fn push(&mut self, source: StreamSource<'a>, frame: StreamFrame<'a>) -> Result<()> {
        let body = within(source.bytes(), frame.body.clone())?;
        let message = &frame.message;
        let header_work = addressable(metadata_bound(frame.header.len()))?;
        let mut cost = match message.header_as_schema() {
            Some(schema) => self.push_schema_cost(schema, header_work)?,
            None => FrameCost::message(header_work),
        };
        if let Some(batch) = stream_batch_header(message) {
            cost = self.push_batch_cost(message, batch, body, cost)?;
        }
        if source.needs_copy(body, true) {
            cost = addressable(cost.copied(body.len()))?;
        }
        let kind = message.header_type();
        self.cost = addressable(self.cost.with(cost, kind == rtdb_arrow_ipc::MessageHeader::RecordBatch, kind == rtdb_arrow_ipc::MessageHeader::DictionaryBatch))?;
        let storage = cost.storage();
        if let Ok(frames) = &mut self.frames && let Err(error) = frames.push(AdmittedFrame { source, frame, storage }) {
            // A late malformed frame takes precedence over cache admission.
            self.frames = Err(error);
        }
        Ok(())
    }

    pub(super) fn decode(self, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let mut frames = self.frames?.into_iter();
        let first = frames.next().ok_or_else(|| invalid("Arrow stream has no schema"))?;
        if !first.frame.body.is_empty() { return Err(invalid("Arrow schema has a body")); }
        let mut schema_charge = memory.reserve(first.storage)?;
        let schema = decoded_schema::adapt(&Arc::new(decode_schema_message(first.frame.message)?))?;
        sole_grant(&mut schema_charge)?.settle_to(retained_stream_schema_bound(&schema)?)?;
        let bound = addressable(self.cost.reserved(first.storage))?;
        let mut charge = memory.reserve(bound)?;
        let grant = sole_grant(&mut charge)?;
        let dense_unions = schema.fields().iter().any(|field| contains_dense_union(field.data_type()));
        let mut dictionaries = StreamDictionaries::new();
        let mut pages = Vec::with_capacity(self.cost.pages());
        for frame in frames {
            let frame_charge = grant.split_off(frame.storage)?;
            if let Some(page) = frame.decode(&schema, &schema_charge, dense_unions, &mut dictionaries, frame_charge, memory)? {
                pages.push(page);
            }
        }
        Ok(OwnedStream { schema, pages, _schema_reservation: schema_charge })
    }

    pub(super) fn decode_with_schema(self, schema: SchemaRef, memory: &Arc<MemoryBudget>) -> Result<OwnedStream> {
        let frames = self.frames?;
        let schema_charge = memory.reserve(retained_stream_schema_bound(&schema)?)?;
        let bound = addressable(self.cost.reserved(0))?;
        let mut charge = memory.reserve(bound)?;
        let grant = sole_grant(&mut charge)?;
        let dense_unions = schema.fields().iter().any(|field| contains_dense_union(field.data_type()));
        let mut dictionaries = StreamDictionaries::new();
        let mut pages = Vec::with_capacity(self.cost.pages());
        for frame in frames {
            let frame_charge = grant.split_off(frame.storage)?;
            if let Some(page) = frame.decode(&schema, &schema_charge, dense_unions, &mut dictionaries, frame_charge, memory)? {
                pages.push(page);
            }
        }
        Ok(OwnedStream { schema, pages, _schema_reservation: schema_charge })
    }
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
pub(super) fn block_message_bound(
    message: &rtdb_arrow_ipc::Message<'_>, metadata_length: usize, body_length: usize, compressed_length: impl FnMut(usize) -> Result<i64>,
) -> Result<usize> {
    let Some(batch) = stream_batch_header(message).filter(|batch| batch.compression().is_none()) else {
        return message_bound(message, metadata_length, body_length, arrow_descriptors, compressed_length);
    };
    if !admission_step::message_body_fits(usize::try_from(message.bodyLength()).map_err(invalid)?, body_length) { return Err(invalid("Arrow message body is truncated")); }
    let described = record_field_bound(addressable(metadata_bound(metadata_length))?, batch, arrow_descriptors)?;
    let mut copies = addressable(BlockCopies::of(body_length))?;
    for buffer in batch.buffers().into_iter().flatten() {
        let (span, length, _) = decoded_buffer_span(buffer, body_length, false, |_| Err(invalid("An uncompressed Arrow buffer has no length prefix")))?;
        copies = addressable(copies.with(span.start, length))?;
    }
    // Unknown null counts are written into a copy of the whole block where the file has dictionaries.
    let unknown = batch.nodes().is_some_and(|nodes| nodes.iter().any(|node| node.null_count() < 0));
    addressable(copies.total(described, unknown))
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
pub(super) fn record_batch_descriptor_bound(batch: rtdb_arrow_ipc::RecordBatch<'_>) -> Result<usize> {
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

pub(super) fn codec_workspace(batch: rtdb_arrow_ipc::RecordBatch<'_>) -> Result<usize> {
    match batch.compression() {
        None => Ok(0),
        Some(compression) => codec_workspace_bytes(compression.codec())
            .ok_or_else(|| invalid("Unknown Arrow compression codec")),
    }
}

pub(super) fn codec_workspace_bytes(codec: rtdb_arrow_ipc::CompressionType) -> Option<usize> {
    let tag = match codec {
        rtdb_arrow_ipc::CompressionType::LZ4_FRAME => 0,
        rtdb_arrow_ipc::CompressionType::ZSTD => 1,
        _ => 2,
    };
    admission_step::codec_workspace_for_kind(tag)
}

pub(super) fn compressed_buffer_length(body: &[u8], start: usize) -> Result<i64> {
    let prefix: [u8; 8] = body.get(start..allocation_add(start, 8)?).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))?.try_into().map_err(invalid)?;
    Ok(i64::from_le_bytes(prefix))
}

fn decoded_buffer_length(buffer: &rtdb_arrow_ipc::Buffer, body_length: usize, compressed: bool, compressed_length: impl FnOnce(usize) -> Result<i64>) -> Result<(usize, bool)> {
    let (_, decoded, decompresses) = decoded_buffer_span(buffer, body_length, compressed, compressed_length)?;
    Ok((decoded, decompresses))
}

pub(super) fn decoded_buffer_span(
    buffer: &rtdb_arrow_ipc::Buffer, body_length: usize, compressed: bool,
    compressed_length: impl FnOnce(usize) -> Result<i64>,
) -> Result<(Range<usize>, usize, bool)> {
    checked_buffer_layout(buffer, body_length, compressed, compressed_length).map_err(|error| match error {
        BufferLayoutError::Unfit(LayoutFault::NotACount) => invalid(NOT_A_COUNT),
        BufferLayoutError::Unfit(LayoutFault::Overflow) => invalid("Arrow allocation exceeds addressable memory"),
        BufferLayoutError::Unfit(LayoutFault::Outside) => invalid("Arrow buffer exceeds its message body"),
        BufferLayoutError::Unfit(LayoutFault::MissingPrefix) => invalid("Compressed Arrow buffer has no length"),
        BufferLayoutError::Read(error) => error,
    })
}

pub(super) const NOT_A_COUNT: &str = "An Arrow buffer states a negative offset or length, or one too large to address";

pub(super) enum BufferLayoutError<E> {
    Unfit(LayoutFault),
    Read(E),
}

/// Where `buffer` lies in its body, how many bytes it decodes to, and whether a codec makes them. `compressed_length` reads
/// the length that stands at the start of a compressed buffer.
pub(super) fn checked_buffer_layout<E>(
    buffer: &rtdb_arrow_ipc::Buffer,
    body_length: usize,
    compressed: bool,
    compressed_length: impl FnOnce(usize) -> std::result::Result<i64, E>,
) -> std::result::Result<(Range<usize>, usize, bool), BufferLayoutError<E>> {
    let span = placed(buffer.offset(), buffer.length(), body_length).map_err(BufferLayoutError::Unfit)?;
    let length = span.len();
    if !prefixed(length, compressed).map_err(BufferLayoutError::Unfit)? { return Ok((span, length, false)); }
    let stated = compressed_length(span.start).map_err(BufferLayoutError::Read)?;
    let (decoded, decompresses) = content(length, stated).map_err(BufferLayoutError::Unfit)?;
    Ok((span, decoded, decompresses))
}

pub(super) fn validate_lz4_lengths(message: &rtdb_arrow_ipc::Message<'_>, body: &[u8]) -> Result<()> {
    let Some(batch) = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|batch| batch.data())) else { return Ok(()); };
    validate_lz4_batch(batch, body)
}

pub(super) fn validate_lz4_batch(batch: rtdb_arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<()> {
    if !batch.compression().is_some_and(|compression| compression.codec() == rtdb_arrow_ipc::CompressionType::LZ4_FRAME) { return Ok(()); }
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
        Lz4FrameError::Oversize => invalid("LZ4 data exceeds its declared Arrow buffer length"),
        Lz4FrameError::Short => invalid("LZ4 data differs from its declared Arrow buffer length"),
    })
}

pub(super) enum Lz4FrameError {
    Read(std::io::Error),
    Oversize,
    Short,
}

pub(super) fn check_lz4_frame(bytes: &[u8], expected: usize) -> std::result::Result<(), Lz4FrameError> {
    let mut decoder = lz4_flex::frame::FrameDecoder::new(bytes);
    let mut decoded = 0usize;
    loop {
        let block = decoder.fill_buf().map_err(Lz4FrameError::Read)?.len();
        if block == 0 { break; }
        decoded = decoded_after(decoded, block, expected).ok_or(Lz4FrameError::Oversize)?;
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

pub(super) fn visit_stream_frames<'a>(bytes: &'a [u8], terminated: bool, mut visit: impl FnMut(StreamFrame<'a>) -> Result<()>) -> Result<()> {
    let mut position = 0;
    while position < bytes.len() {
        let Some(frame) = stream_message(bytes, &mut position)? else {
            if !admission_step::stream_end_marker_valid(terminated, position, bytes.len()) {
                return Err(invalid("Bytes follow IPC stream end marker"));
            }
            return Ok(());
        };
        visit(frame)?;
    }
    if admission_step::stream_eof_valid(terminated) { Ok(()) } else { Err(invalid("IPC stream has no end marker")) }
}

pub(super) struct StreamFrame<'a> {
    pub(super) header: &'a [u8],
    pub(super) message: rtdb_arrow_ipc::Message<'a>,
    pub(super) body: Range<usize>,
}

pub(super) fn stream_message<'a>(bytes: &'a [u8], position: &mut usize) -> Result<Option<StreamFrame<'a>>> {
    let place = metadata_place(bytes, *position).map_err(|fault| message_fault(fault, "Arrow stream metadata is truncated"))?;
    if place.is_empty() {
        *position = place.end;
        return Ok(None);
    }
    let metadata_end = place.end;
    let header = within(bytes, place)?;
    let message = rtdb_arrow_ipc::root_as_message(header).map_err(invalid)?;
    let body = body_place(metadata_end, message.bodyLength(), bytes.len())
        .map_err(|fault| message_fault(fault, "Arrow stream body is truncated"))?;
    *position = body.end;
    Ok(Some(StreamFrame { header, message, body }))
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

/// A bound that some `usize` holds.
pub(super) fn addressable<T>(bound: Option<T>) -> Result<T> { bound.ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }
pub(super) fn allocation_add(left: usize, right: usize) -> Result<usize> { addressable(admission_step::checked_allocation_add(left, right)) }
pub(super) fn allocation_mul(left: usize, right: usize) -> Result<usize> { addressable(admission_step::checked_allocation_mul(left, right)) }

pub(super) fn dictionary_count(schema: &Schema) -> Result<usize> { Ok(rtdb_columnar::ipc::schema_metrics(schema, 64)?.1) }
