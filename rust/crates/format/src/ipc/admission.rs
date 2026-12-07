//! Arrow IPC layout inspection, memory admission bounds, and stream admission.

use std::collections::HashMap;
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::ArrayRef;
use arrow_buffer::Buffer;
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef, UnionMode};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::OwnedBatch;
use rtdb_value::error::Result;

use super::{
    decoded_schema, invalid, read_error,
    read::{
        OwnedStream, StreamSource, align_ipc_block, decode_schema_message, decode_stream_batch,
        normalize_message_null_counts, revalidate_normalized_message, schema_message_metadata,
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
        allocation_add(allocation_add(allocation_mul(self.footer_encoded_bytes, 16)?, 65_536)?, self.dictionary_decoding_bound)
    }

    /// Reserve this bound while retaining every decoded batch, dictionary and schema from the file.
    pub fn full_allocation_bound(&self) -> Result<usize> {
        self.page_decoding_bounds.iter().try_fold(self.opening_allocation_bound()?, |bytes, page| allocation_add(bytes, *page))
    }
}

pub fn inspect_file<R: Read + Seek + ?Sized>(reader: &mut R) -> Result<FileLayout> {
    inspect_file_reserved(reader, |_| Ok(()))
}

/// Acquires a caller-owned guard before each footer or message allocation and retains it while those bytes are inspected.
pub fn inspect_file_reserved<R: Read + Seek + ?Sized, G>(reader: &mut R, mut reserve: impl FnMut(usize) -> Result<G>) -> Result<FileLayout> {
    let end = reader.seek(SeekFrom::End(0)).map_err(read_error)?;
    if end < 10 { return Err(invalid("Arrow file is shorter than its footer")); }
    reader.seek(SeekFrom::End(-10)).map_err(read_error)?;
    let mut tail = [0u8; 10];
    reader.read_exact(&mut tail).map_err(read_error)?;
    let footer_length = arrow_ipc::reader::read_footer_length(tail).map_err(invalid)?;
    let footer_start = end.checked_sub(10 + footer_length as u64).ok_or_else(|| invalid("Arrow footer exceeds its file"))?;
    let _footer = reserve(footer_length.checked_mul(2).and_then(|size| size.checked_add(65_536)).ok_or_else(|| invalid("Arrow inspection allocation overflow"))?)?;
    reader.seek(SeekFrom::Start(footer_start)).map_err(read_error)?;
    let mut bytes = Vec::new();
    bytes.try_reserve_exact(footer_length).map_err(invalid)?;
    bytes.resize(footer_length, 0);
    reader.read_exact(&mut bytes).map_err(read_error)?;
    let footer = arrow_ipc::root_as_footer(&bytes).map_err(invalid)?;
    validate_decimal_metadata(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?)?;
    let size = |block: &arrow_ipc::Block| -> Result<usize> {
        let metadata = usize::try_from(block.metaDataLength()).map_err(invalid)?;
        let body = usize::try_from(block.bodyLength()).map_err(invalid)?;
        metadata.checked_add(body).ok_or_else(|| invalid("Arrow page length overflow"))
    };
    let mut layout = FileLayout { footer_encoded_bytes: footer_length + 10, dictionary_encoded_bytes: 0, page_encoded_bytes: Vec::new(), dictionary_decoding_bound: 0, page_decoding_bounds: Vec::new(), uncompressed: true };
    for (block, dictionary) in footer.dictionaries().into_iter().flat_map(|blocks| blocks.iter().map(|block| (block, true))).chain(footer.recordBatches().into_iter().flat_map(|blocks| blocks.iter().map(|block| (block, false)))) {
        let offset = u64::try_from(block.offset()).map_err(invalid)?;
        let block_size = size(block)?;
        if offset.checked_add(block_size as u64).is_none_or(|end| end > footer_start) { return Err(invalid("Arrow block exceeds data region")); }
        let metadata_length = usize::try_from(block.metaDataLength()).map_err(invalid)?;
        let _message = reserve(metadata_length)?;
        let mut metadata = vec![0; metadata_length];
        reader.seek(SeekFrom::Start(offset)).map_err(read_error)?;
        reader.read_exact(&mut metadata).map_err(read_error)?;
        let mut prefix = 0;
        let mut length = inspection_i32(&metadata, &mut prefix)?;
        if length == -1 { length = inspection_i32(&metadata, &mut prefix)?; }
        let header_end = allocation_add(prefix, usize::try_from(length).map_err(invalid)?)?;
        let header = metadata.get(prefix..header_end).ok_or_else(|| invalid("Arrow block header exceeds its metadata"))?;
        let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
        if dictionary != message.header_as_dictionary_batch().is_some() { return Err(invalid("Arrow block type differs from its footer inventory")); }
        let body_length = usize::try_from(block.bodyLength()).map_err(invalid)?;
        if usize::try_from(message.bodyLength()).map_err(invalid)? != body_length { return Err(invalid("Arrow block and message body lengths differ")); }
        let body_start = offset.checked_add(metadata_length as u64).ok_or_else(|| invalid("Arrow body offset overflow"))?;
        let bound = message_bound(&message, metadata_length, body_length, arrow_descriptors, |start| {
            reader.seek(SeekFrom::Start(body_start.checked_add(start as u64).ok_or_else(|| invalid("Arrow buffer offset overflow"))?)).map_err(read_error)?;
            let mut bytes = [0; 8]; reader.read_exact(&mut bytes).map_err(read_error)?;
            Ok(i64::from_le_bytes(bytes))
        })?;
        if let Some(batch) = message.header_as_record_batch() {
            layout.uncompressed &= batch.compression().is_none();
            layout.page_encoded_bytes.push(block_size);
            layout.page_decoding_bounds.push(bound);
        } else if let Some(dictionary) = message.header_as_dictionary_batch() {
            layout.uncompressed &= dictionary.data().ok_or_else(|| invalid("Arrow dictionary has no batch"))?.compression().is_none();
            layout.dictionary_encoded_bytes = allocation_add(layout.dictionary_encoded_bytes, block_size)?;
            layout.dictionary_decoding_bound = allocation_add(layout.dictionary_decoding_bound, bound)?;
        } else { return Err(invalid("Arrow data block has no record batch")); }
    }
    Ok(layout)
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
}

impl<'a> StreamAdmission<'a> {
    pub(super) fn new(memory: &Arc<MemoryBudget>) -> Self {
        Self { frames: memory.reserve(0).map(|grant| (Vec::new(), grant)), storage: 0, scratch: 0,
            pages: 0, dictionaries: 0 }
    }

    pub(super) fn push(&mut self, source: StreamSource<'a>, frame: StreamFrame<'a>) -> Result<()> {
        let body = &source.bytes()[frame.body.clone()];
        let message = &frame.message;
        let header_work = allocation_add(8192, allocation_mul(frame.header.len(), 16)?)?;
        let mut storage = 8192;
        let mut scratch = header_work;
        if let Some(schema) = message.header_as_schema() {
            storage = stream_schema_bound(schema, header_work)?;
            scratch = storage;
        }
        if let Some(batch) = stream_batch_header(message) {
            let workspace = codec_workspace(batch)?;
            storage = allocation_add(storage, record_batch_descriptor_bound(batch)?)?;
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
        let bound = allocation_add(allocation_add(self.storage, self.scratch)?, inventory)?;
        let (frames, _frame_charge) = self.frames?;
        let mut charge = memory.reserve(bound)?;
        let grant = Arc::get_mut(&mut charge).expect("IPC stream owns its grant");
        let mut frames = frames.into_iter();
        let first = frames.next().ok_or_else(|| invalid("Arrow stream has no schema"))?;
        if !first.frame.body.is_empty() { return Err(invalid("Arrow schema has a body")); }
        let mut schema_charge = grant.split_off(first.storage)?;
        let schema = decoded_schema::adapt(&Arc::new(decode_schema_message(first.frame.message)?))?;
        Arc::get_mut(&mut schema_charge).expect("IPC schema owns its grant").shrink_to(retained_stream_schema_bound(&schema)?)?;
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
    let grant = Arc::get_mut(grant).expect("IPC frame cache owns its grant");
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
    ) -> Result<Option<OwnedBatch>> {
        let grant = Arc::get_mut(&mut frame_charge).expect("IPC frame owns its grant");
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
            return Ok(Some(
                OwnedBatch::with_funded_columns(
                    funded.as_record_batch().clone(),
                    Arc::new(memory.empty_reservation()),
                )
                .with_schema_reservation(Arc::clone(schema_charge)),
            ));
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
    values: HashMap<i64, FundedColumn>,
}

impl StreamDictionaries {
    fn new() -> Self {
        Self { values: HashMap::new() }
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
    framed_message_bound(header, body, metadata_length, row_descriptors)
}

pub(super) fn framed_message_bound(header: &[u8], body: &[u8], metadata_length: usize, field_bound: fn(usize) -> Result<usize>) -> Result<usize> {
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    if let Some(schema) = message.header_as_schema() { validate_decimal_metadata(schema)?; }
    message_bound(&message, metadata_length, body.len(), field_bound, |start| compressed_buffer_length(body, start))
}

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
pub fn record_batch_descriptor_bound(batch: arrow_ipc::RecordBatch<'_>) -> Result<usize> {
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
    match batch.compression().map(|compression| compression.codec()) {
        None => Ok(0),
        Some(arrow_ipc::CompressionType::LZ4_FRAME) => Ok(64 << 20),
        Some(arrow_ipc::CompressionType::ZSTD) => Ok(1 << 20),
        _ => Err(invalid("Unknown Arrow compression codec")),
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
    let start = usize::try_from(buffer.offset()).map_err(invalid)?;
    let length = usize::try_from(buffer.length()).map_err(invalid)?;
    let end = allocation_add(start, length)?;
    if end > body_length { return Err(invalid("Arrow buffer exceeds its message body")); }
    let span = start..end;
    if !compressed || length == 0 { return Ok((span, length, false)); }
    if length < 8 { return Err(invalid("Compressed Arrow buffer has no length")); }
    let decoded = compressed_length(start)?;
    if decoded == -1 { Ok((span, length - 8, false)) } else { Ok((span, usize::try_from(decoded).map_err(invalid)?, decoded > 0)) }
}

pub(super) fn decoded_buffer_bound(length: usize) -> Result<usize> { allocation_add(allocation_mul(length, 4)?, 512) }

pub(super) fn validate_lz4_lengths(message: &arrow_ipc::Message<'_>, body: &[u8]) -> Result<()> {
    let Some(batch) = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch().and_then(|batch| batch.data())) else { return Ok(()); };
    validate_lz4_batch(batch, body)
}

pub(super) fn validate_lz4_batch(batch: arrow_ipc::RecordBatch<'_>, body: &[u8]) -> Result<()> {
    if !batch.compression().is_some_and(|compression| compression.codec() == arrow_ipc::CompressionType::LZ4_FRAME) { return Ok(()); }
    if let Some(buffers) = batch.buffers() {
        for buffer in buffers {
            let start = usize::try_from(buffer.offset()).map_err(invalid)?;
            let length = usize::try_from(buffer.length()).map_err(invalid)?;
            let bytes = body.get(start..allocation_add(start, length)?).ok_or_else(|| invalid("Arrow buffer exceeds its message body"))?;
            if bytes.is_empty() { continue; }
            let prefix: [u8; 8] = bytes.get(..8).ok_or_else(|| invalid("Compressed Arrow buffer has no length"))?.try_into().map_err(invalid)?;
            let expected = i64::from_le_bytes(prefix);
            if expected == -1 || expected == 0 { continue; }
            let expected = usize::try_from(expected).map_err(invalid)?;
            validate_lz4_frame(&bytes[8..], expected)?;
        }
    }
    Ok(())
}

pub(super) fn validate_lz4_frame(bytes: &[u8], expected: usize) -> Result<()> {
    let mut decoder = lz4_flex::frame::FrameDecoder::new(bytes);
    let mut scratch = [0; 8192];
    let mut decoded = 0;
    loop {
        let read = decoder.read(&mut scratch).map_err(invalid)?;
        if read == 0 { break; }
        decoded = allocation_add(decoded, read)?;
        if decoded > expected { return Err(invalid("LZ4 data exceeds its declared Arrow buffer length")); }
    }
    if decoded != expected { return Err(invalid("LZ4 data differs from its declared Arrow buffer length")); }
    Ok(())
}

/// Bounds all messages retained by a decoded IPC stream, including dictionaries.
/// The encoded input has a separate lifetime and must retain its own allocation charge.
pub fn stream_allocation_bound(bytes: &[u8]) -> Result<usize> {
    stream_bound(bytes, false, row_descriptors)
}

/// Checks a complete, bounded IPC stream before decoding it one batch at a time.
pub fn validate_complete_stream(bytes: &[u8]) -> Result<()> {
    stream_bound(bytes, true, arrow_descriptors).map(drop)
}

fn stream_bound(bytes: &[u8], terminated: bool, field_bound: fn(usize) -> Result<usize>) -> Result<usize> {
    let mut bound = 8192;
    visit_stream_frames(bytes, terminated, |frame| {
        if let Some(schema) = frame.message.header_as_schema() { validate_decimal_metadata(schema)?; }
        let body = &bytes[frame.body];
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
    let mut length = inspection_i32(bytes, position)?;
    if length == -1 { length = inspection_i32(bytes, position)?; }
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
    let tail = bytes.get(bytes.len().checked_sub(10).ok_or_else(|| invalid("Arrow file is shorter than its footer"))?..).ok_or_else(|| invalid("Arrow footer is truncated"))?;
    let footer_length = arrow_ipc::reader::read_footer_length(tail.try_into().map_err(invalid)?).map_err(invalid)?;
    let footer_start = bytes.len().checked_sub(allocation_add(10, footer_length)?).ok_or_else(|| invalid("Arrow footer exceeds its file"))?;
    let footer = arrow_ipc::root_as_footer(&bytes[footer_start..bytes.len() - 10]).map_err(invalid)?;
    validate_decimal_metadata(footer.schema().ok_or_else(|| invalid("Arrow footer has no schema"))?)?;
    let mut bound = allocation_add(allocation_mul(footer_length, 64)?, 65_536)?;
    for block in footer.dictionaries().into_iter().flat_map(|blocks| blocks.iter()).chain(footer.recordBatches().into_iter().flat_map(|blocks| blocks.iter())) {
        let start = usize::try_from(block.offset()).map_err(invalid)?;
        let metadata_end = allocation_add(start, usize::try_from(block.metaDataLength()).map_err(invalid)?)?;
        let body_end = allocation_add(metadata_end, usize::try_from(block.bodyLength()).map_err(invalid)?)?;
        if body_end > footer_start { return Err(invalid("Arrow block exceeds its data region")); }
        let mut header_start = start;
        let mut length = inspection_i32(bytes, &mut header_start)?;
        if length == -1 { length = inspection_i32(bytes, &mut header_start)?; }
        let header_end = allocation_add(header_start, usize::try_from(length).map_err(invalid)?)?;
        if header_end > metadata_end { return Err(invalid("Arrow block header exceeds its metadata")); }
        bound = allocation_add(bound, framed_message_allocation_bound(&bytes[header_start..header_end], &bytes[metadata_end..body_end], metadata_end - start)?)?;
    }
    Ok(bound)
}

pub(super) fn inspection_i32(bytes: &[u8], position: &mut usize) -> Result<i32> {
    let end = allocation_add(*position, 4)?;
    let value = i32::from_le_bytes(bytes.get(*position..end).ok_or_else(|| invalid("Arrow IPC prefix is truncated"))?.try_into().map_err(invalid)?);
    *position = end;
    Ok(value)
}
pub(super) fn allocation_add(left: usize, right: usize) -> Result<usize> { left.checked_add(right).ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }
pub(super) fn allocation_mul(left: usize, right: usize) -> Result<usize> { left.checked_mul(right).ok_or_else(|| invalid("Arrow allocation exceeds addressable memory")) }

/// Bounds schema clones, decimal translation tables and encoded schema/footer scratch without allocating.
/// Reserve before encoding, and retain the guard until the derived schema objects are released.
pub fn schema_translation_bound(schema: &Schema) -> Result<usize> { Ok(schema_metrics(schema, 64)?.0) }
pub(super) fn dictionary_count(schema: &Schema) -> Result<usize> { Ok(schema_metrics(schema, 64)?.1) }
pub(super) fn schema_metadata_bound(entries: &HashMap<String, String>) -> Result<usize> {
    entries.iter().try_fold(0, |bytes, (key, value)| allocation_add(bytes, allocation_add(512, allocation_mul(allocation_add(key.len(), value.len())?, 16)?)?))
}

pub(super) fn field_metadata_bound(field: &arrow_schema::Field) -> Result<usize> {
    allocation_add(allocation_mul(field.name().len(), 16)?, schema_metadata_bound(field.metadata())?)
}

pub(super) fn schema_metrics(schema: &Schema, max_depth: usize) -> Result<(usize, usize)> {
    fn field(value: &arrow_schema::Field, depth: usize, max_depth: usize) -> Result<(usize, usize)> {
        let (bytes, dictionaries) = data_type(value.data_type(), depth, max_depth)?;
        Ok((allocation_add(bytes, field_metadata_bound(value)?)?, dictionaries))
    }
    fn data_type(value: &arrow_schema::DataType, depth: usize, max_depth: usize) -> Result<(usize, usize)> {
        use arrow_schema::DataType;
        if depth > max_depth { return Err(invalid("Arrow schema exceeds the encoding depth limit")); }
        let mut bytes = 4096; let mut dictionaries = 0;
        let mut add = |(next_bytes, next_dictionaries)| -> Result<()> { bytes = allocation_add(bytes, next_bytes)?; dictionaries = allocation_add(dictionaries, next_dictionaries)?; Ok(()) };
        match value {
            DataType::Struct(fields) => for value in fields { add(field(value, depth + 1, max_depth)?)?; },
            DataType::Union(fields, _) => for (_, value) in fields.iter() { add(field(value, depth + 1, max_depth)?)?; },
            DataType::List(value) | DataType::LargeList(value) | DataType::ListView(value) | DataType::LargeListView(value) | DataType::FixedSizeList(value, _) | DataType::Map(value, _) => add(field(value, depth + 1, max_depth)?)?,
            DataType::RunEndEncoded(ends, values) => { add(field(ends, depth + 1, max_depth)?)?; add(field(values, depth + 1, max_depth)?)?; }
            DataType::Dictionary(key, value) => { add(data_type(key, depth + 1, max_depth)?)?; add(data_type(value, depth + 1, max_depth)?)?; add((0, 1))?; }
            DataType::Timestamp(_, Some(zone)) => add((allocation_mul(zone.len(), 16)?, 0))?,
            _ => {}
        }
        Ok((bytes, dictionaries))
    }
    schema.fields().iter().try_fold((allocation_add(65_536, schema_metadata_bound(schema.metadata())?)?, 0), |(bytes, dictionaries), value| {
        let (next_bytes, next_dictionaries) = field(value, 0, max_depth)?;
        Ok((allocation_add(bytes, next_bytes)?, allocation_add(dictionaries, next_dictionaries)?))
    })
}

/// Validates the schema metadata and bounds decoding an unframed IPC Schema header with no body.
pub fn schema_header_allocation_bound(header: &[u8]) -> Result<usize> {
    let message = arrow_ipc::root_as_message(header).map_err(invalid)?;
    let schema = message.header_as_schema().ok_or_else(|| invalid("Arrow stream has no schema"))?;
    if message.bodyLength() != 0 { return Err(invalid("Arrow schema has a body")); }
    let header_work = allocation_add(8192, allocation_mul(header.len(), 16)?)?;
    stream_schema_bound(schema, header_work)
}

/// Decodes an unframed IPC Schema message with full-width decimal scales.
