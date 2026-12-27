//! Arrow IPC file, stream, and schema message writers.

use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow_array::RecordBatch;
use rtdb_arrow_ipc::writer::{
    CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions,
    StreamWriter, write_message,
};
use arrow_schema::{ArrowError, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::{memory::{MemoryBudget, MemoryReservation}, paid::PaidVec};
use rtdb_columnar::ipc::{message_frame::{MessageFrame, placed_buffer}, message_place::{metadata_place, put_message, stated_metadata}, schema_translation_bound};
use rtdb_layout::Paging;
use rtdb_value::error::{Anomaly, Result};

use super::{
    STREAM_ALIGNMENT,
    admission::{
        allocation_add, allocation_mul, dictionary_count,
    },
    canonical, decoded_schema::normalize_stream_slices, funded::sole_grant, invalid,
    read::message_fault,
    write_step,
    zeros,
};

/// Each writer here takes a budget, which pays for the copies that clear a page. The caller reserves the rest.
pub fn write_file(schema: &Schema, pages: &[RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
    write_file_pages(schema, pages, memory)
}

pub fn write_file_pages<'a>(
    schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    write_file_pages_to(schema, pages, Vec::new(), memory)
}

pub(crate) fn write_file_pages_to<'a, W: Write>(
    schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, sink: W, memory: &Arc<MemoryBudget>,
) -> Result<W> {
    let mut writer = CanonicalFile::new(sink, schema)?;
    for page in pages { writer.write(page, memory)?; }
    writer.finish()
}

/// `page` encoded as one record-batch block of exactly the given metadata and body lengths, padded with zeros, so that
/// it stands in for a block of those lengths in a file whose footer stays as written; refused where it outgrows either.
pub fn encode_padded_page(
    schema: &Schema, page: &RecordBatch, metadata_length: i32, body_length: i64, memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    canonical::encode_padded_record_batch(schema, page, metadata_length, body_length, memory)
}

/// An Arrow file of `schema` whose record-batch blocks are `blocks`, each an encoded block with its metadata and body
/// lengths, in order, with the page of the file's [`crate::ipc::pages::ARROW_FILE`] layout each block is.
pub fn write_prepared_file(schema: &Schema, blocks: &[(Vec<u8>, i32, i64)]) -> Result<(Vec<u8>, Vec<u32>)> {
    let mut writer = canonical::FileWriter::new(Vec::new(), schema)?;
    let mut offsets = Vec::with_capacity(blocks.len());
    for (block, metadata_length, body_length) in blocks {
        offsets.push(writer.position());
        writer.write_prepared(schema, block, *metadata_length, *body_length)?;
    }
    let bytes = writer.finish()?;
    let layout = super::pages::ARROW_FILE.layout_bytes(&bytes)?;
    let mut starts = Vec::with_capacity(layout.page_count());
    let mut at = 0u64;
    for page in layout.pages() {
        starts.push(at);
        at += page.iter().map(|chunk| u64::from(chunk.length)).sum::<u64>();
    }
    let pages = offsets.iter().map(|offset| starts.iter().position(|start| start == offset)
        .and_then(|page| u32::try_from(page).ok())
        .ok_or_else(|| invalid("A prepared block starts no page of its file"))).collect::<Result<Vec<_>>>()?;
    Ok((bytes, pages))
}

/// Incremental canonical RTDB IPC encoder. The sink owns its byte admission, while
/// the encoder funds schema, per-page scratch, and the final footer.
pub struct ArrowFileEncoder<W: Write> {
    file: CanonicalFile<W>,
    schema: Arc<MemoryReservation>,
    blocks: Arc<MemoryReservation>,
    per_page: usize,
}

/// An IPC sink whose encoded bytes keep their memory admission when shared with storage.
pub struct ArrowFileBuffer {
    bytes: PaidVec<u8>,
    failure: Option<Anomaly>,
}

impl ArrowFileBuffer {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { bytes: PaidVec::with_capacity(memory, 4096)?, failure: None })
    }

    pub fn finish<T>(self, result: Result<T>) -> Result<(bytes::Bytes, T)> {
        if let Some(error) = &self.failure { return Err(error.clone()); }
        let value = result?;
        Ok((bytes::Bytes::from_owner(self), value))
    }
}

impl AsRef<[u8]> for ArrowFileBuffer {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

impl Write for ArrowFileBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self.bytes.append(bytes) {
            Ok(()) => Ok(bytes.len()),
            Err(error) => {
                self.failure = Some(error.clone());
                Err(std::io::Error::other(error))
            }
        }
    }

    fn flush(&mut self) -> std::io::Result<()> { Ok(()) }
}

/// A canonical record-batch frame that can be placed at any position in a file of the same schema.
#[derive(Clone)]
pub struct PreparedArrowPage {
    schema: SchemaRef,
    metadata_length: i32,
    body_length: i64,
    frame: bytes::Bytes,
    _schema: Arc<MemoryReservation>,
}

impl PreparedArrowPage {
    pub fn encode(page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let schema = page.schema();
        let schema_charge = memory.reserve(schema_translation_bound(&schema)?)?;
        let scratch = write_step::page_scratch_bytes(schema_charge.bytes(), page.get_array_memory_size())
            .ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
        let _scratch = memory.reserve(scratch)?;
        let mut frame = ArrowFileBuffer::new(memory)?;
        let encoded = canonical::encode_record_batch(&schema, page, memory, &mut frame);
        let (frame, (metadata_length, body_length)) = frame.finish(encoded)?;
        Ok(Self { schema, metadata_length, body_length, frame, _schema: schema_charge })
    }
}

impl<W: Write> ArrowFileEncoder<W> {
    pub fn new(sink: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let grant = memory.reserve(schema_translation_bound(schema)?)?;
        let per_page = write_step::block_bound_bytes(dictionary_count(schema)?)
            .ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
        let blocks = memory.reserve(0)?;
        let file = CanonicalFile::new(sink, schema)?;
        Ok(Self { file, schema: grant, blocks, per_page })
    }

    pub fn write(&mut self, page: &RecordBatch) -> Result<()> {
        let scratch = write_step::page_scratch_bytes(self.schema.bytes(), page.get_array_memory_size())
            .ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
        let _scratch = self.schema.budget().reserve(scratch)?;
        self.reserve_block()?;
        self.file.write(page, self.schema.budget())
    }

    pub fn write_prepared(&mut self, page: &PreparedArrowPage) -> Result<()> {
        self.reserve_block()?;
        self.file.writer.write_prepared(&page.schema, &page.frame, page.metadata_length, page.body_length)
    }

    fn reserve_block(&mut self) -> Result<()> {
        sole_grant(&mut self.blocks)?.extend(self.per_page)
    }

    pub fn finish(self) -> Result<W> {
        let footer = allocation_add(self.schema.bytes(), self.blocks.bytes())?;
        let _footer = self.schema.budget().reserve(footer)?;
        self.file.finish()
    }
}

/// Canonical RTDB Arrow V5 file writer: magic padded to eight bytes, schema and batch frames,
/// standard end-of-stream marker, footer, footer length, and trailing magic.
struct CanonicalFile<W: Write> {
    writer: canonical::FileWriter<W>,
}

impl<W: Write> CanonicalFile<W> {
    fn new(sink: W, schema: &Schema) -> Result<Self> {
        Ok(Self { writer: canonical::FileWriter::new(sink, schema)? })
    }
    fn validate_batch(&self, page: &RecordBatch) -> Result<()> { self.writer.validate_batch(page) }
    /// The copies that clear `page` are paid from `memory`.
    fn write(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.validate_batch(page)?;
        self.writer.write_batch(page, memory)
    }
    fn sink(&mut self) -> &mut W { self.writer.sink() }
    fn finish(self) -> Result<W> { self.writer.finish() }
}

pub struct ArrowFileWriter<W: Write> {
    writer: CanonicalFile<LimitedFile<W>>,
    memory: Arc<MemoryBudget>,
    schema: Arc<MemoryReservation>,
    blocks: Vec<Arc<MemoryReservation>>,
    block_bound: usize,
}

struct LimitedFile<W: Write> {
    file: BufWriter<W>,
    _buffer: Option<Arc<MemoryReservation>>,
    position: u64,
    limit: u64,
    sha256: Option<sha2::Sha256>,
}

impl<W: Write> Write for LimitedFile<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if !write_step::limited_write_fits(self.position, bytes.len() as u64, self.limit) {
            return Err(std::io::Error::other("Arrow output byte limit exceeded"));
        }
        let count = self.file.write(bytes)?;
        if !write_step::limited_written_count_valid(count, bytes.len()) {
            return Err(std::io::Error::other("Arrow output took more bytes than it was given"));
        }
        let written = bytes.get(..count).ok_or_else(|| std::io::Error::other("Arrow output took more bytes than it was given"))?;
        self.position += count as u64;
        if let Some(hash) = &mut self.sha256 {
            sha2::Digest::update(hash, written);
        }
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> { self.file.flush() }
}

impl<W: Write + Seek> ArrowFileWriter<W> {
    /// Reserves schema translation, block inventory and footer copies for this writer's lifetime.
    /// The file must be empty at offset zero; callers separately reserve each page's encoding scratch.
    pub fn new_reserved(file: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_bounded_reserved(file, schema, u64::MAX, memory)
    }

    /// Buffers small IPC writes under a memory reservation until the file is finished.
    pub fn new_buffered_reserved(file: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_funded_sink(Self::check_empty(file)?, schema, u64::MAX, memory, None, Some(memory.reserve(64 * 1024)?))
    }

    /// Rejects a write before the file would exceed `byte_limit`, including its footer.
    /// Applies both the output-byte limit and the shared schema/footer memory budget.
    /// The file must be empty at offset zero; callers separately reserve each page's encoding scratch.
    pub fn new_bounded_reserved(file: W, schema: &Schema, byte_limit: u64, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_funded_sink(Self::check_empty(file)?, schema, byte_limit, memory, None, None)
    }

    /// Writes the same IPC format while hashing exactly the bytes accepted by the file.
    pub fn new_hashed_bounded_reserved(file: W, schema: &Schema, byte_limit: u64, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_funded_sink(Self::check_empty(file)?, schema, byte_limit, memory, Some(sha2::Digest::new()), None)
    }

    fn check_empty(mut file: W) -> Result<W> {
        let pos = file.stream_position().map_err(invalid)?;
        let end = file.seek(SeekFrom::End(0)).map_err(invalid)?;
        if !write_step::stream_is_empty(pos, end) {
            return Err(invalid("Arrow output file must be empty and positioned at zero"));
        }
        Ok(file)
    }
}

impl<W: Write> ArrowFileWriter<W> {
    /// Writes a complete Arrow file to a fresh append-only sink under the writer's memory reservation.
    pub fn new_reserved_sink(sink: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_funded_sink(sink, schema, u64::MAX, memory, None, None)
    }

    fn new_funded_sink(
        file: W, schema: &Schema, byte_limit: u64, memory: &Arc<MemoryBudget>,
        sha256: Option<sha2::Sha256>, buffer: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let reservation = memory.reserve(schema_translation_bound(schema)?)?;
        let block_bound = write_step::block_bound_bytes(dictionary_count(schema)?)
            .ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
        let capacity = write_step::sink_buffer_capacity(buffer.as_ref().map(|buffer| buffer.bytes()));
        let file = BufWriter::with_capacity(capacity, file);
        let writer = CanonicalFile::new(LimitedFile { file, _buffer: buffer, position: 0, limit: byte_limit, sha256 }, schema)?;
        Ok(Self { writer, memory: Arc::clone(memory), schema: reservation, blocks: Vec::new(), block_bound })
    }

    pub fn bytes_written(&mut self) -> u64 { self.writer.sink().position }

    /// The owner may lower the remaining allowance between writes; already-written bytes must still fit.
    pub fn set_byte_limit(&mut self, byte_limit: u64) -> Result<()> {
        let sink = self.writer.sink();
        if !write_step::byte_limit_admits_position(sink.position, byte_limit) {
            return Err(invalid("Arrow output already exceeds the requested byte limit"));
        }
        sink.limit = byte_limit;
        Ok(())
    }

    pub fn write(&mut self, page: &RecordBatch) -> Result<()> {
        let memory = Arc::clone(&self.memory);
        self.write_page(page, &memory)
    }

    /// Writes a compact event page, charging IPC scratch through the write.
    pub fn write_event_page(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let bound = page.columns().iter().try_fold(schema_translation_bound(page.schema_ref())?, |bytes, column| {
            allocation_add(bytes, allocation_mul(column.get_array_memory_size(), 4)?)
        })?;
        let _encoding = memory.reserve(bound)?;
        self.write_page(page, memory)
    }

    fn write_page(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        self.writer.validate_batch(page)?;
        let block = self.memory.reserve(self.block_bound)?;
        self.writer.write(page, memory)?;
        self.blocks.push(block);
        Ok(())
    }

    /// Finishes the canonical Arrow V5 file and returns the caller-owned sink at its end.
    pub fn finish(self) -> Result<W> {
        self.finish_file()?.file.into_inner().map_err(invalid)
    }

    pub fn finish_hashed(self) -> Result<(u64, [u8; 32])> {
        let file = self.finish_file()?;
        let hash = file.sha256.ok_or_else(|| invalid("Arrow writer was opened without hashing"))?;
        Ok((file.position, sha2::Digest::finalize(hash).into()))
    }

    fn finish_file(self) -> Result<LimitedFile<W>> {
        let footer = write_step::footer_reserve_bytes(self.schema.bytes(), self.blocks.len(), self.block_bound)
            .ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
        let _footer = self.memory.reserve(footer)?;
        self.writer.finish()
    }
}

pub fn write_stream(schema: &Schema, pages: &[RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
    write_stream_to(schema, pages, Vec::new(), memory)
}

/// Encodes a batch independently, with dictionary IDs assigned by its stream schema.
pub(super) fn encode_stream_batch(
    batch: &RecordBatch,
    dictionary_count: usize,
    options: &IpcWriteOptions,
    compression: &mut CompressionContext,
    memory: &Arc<MemoryBudget>,
) -> Result<(Vec<EncodedData>, EncodedData)> {
    let mut tracker = DictionaryTracker::new(false);
    for _ in 0..dictionary_count {
        tracker.next_dict_id();
    }
    encode_tracked_stream_batch(batch, &mut tracker, options, compression, memory, invalid)
}

pub(super) fn encode_tracked_stream_batch(
    batch: &RecordBatch,
    tracker: &mut DictionaryTracker,
    options: &IpcWriteOptions,
    compression: &mut CompressionContext,
    memory: &Arc<MemoryBudget>,
    map_arrow_error: impl FnOnce(ArrowError) -> Anomaly,
) -> Result<(Vec<EncodedData>, EncodedData)> {
    let (normalized, _charges) = normalize_stream_slices(batch, memory)?;
    IpcDataGenerator::default()
        .encode(&normalized, tracker, options, compression)
        .map_err(map_arrow_error)
}

/// The frame of a message, and all of its bytes.
fn encapsulated(metadata: &[u8], body: &[u8]) -> Result<(MessageFrame, usize)> {
    let frame = MessageFrame::of(metadata.len(), true, STREAM_ALIGNMENT)
        .ok_or_else(|| invalid("Arrow IPC metadata exceeds its length field"))?;
    let length = frame.whole(body.len()).ok_or_else(|| invalid("Arrow allocation exceeds addressable memory"))?;
    Ok((frame, length))
}

/// Writes one funded V5 IPC stream message with its continuation marker and eight-byte metadata alignment.
pub fn encapsulate(metadata: &[u8], body: &[u8], memory: &Arc<MemoryBudget>) -> Result<Bytes> {
    let (frame, length) = encapsulated(metadata, body)?;
    let reservation = memory.reserve(length)?;
    let mut output = Vec::with_capacity(length);
    put_message(&mut output, frame, metadata, body);
    Ok(super::funded::RetainedBytes::with_reservation(output, reservation)?.into_bytes())
}

/// Encodes a standard Arrow stream, retaining the caller's alignment and end-marker convention.
/// The caller reserves schema translation and encoding scratch, and retains the returned bytes' allocation charge.
/// `memory` pays for the copies that clear a page, one page at a time.
pub fn write_arrow_stream(
    schema: &Schema, pages: &[RecordBatch], options: IpcWriteOptions, memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    write_prefixed_arrow_stream(schema, pages, options, &[], memory)
}

/// Encodes the IPC stream into the same allocation as its transport prefix.
pub fn write_prefixed_arrow_stream(
    schema: &Schema, pages: &[RecordBatch], options: IpcWriteOptions, prefix: &[u8], memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    let decimal_schema = crate::ipc_decimal::DecimalSchema::new(schema)?;
    for page in pages { decimal_schema.validate_batch(page)?; }
    let mut writer = StreamWriter::try_new_with_options(prefix.to_vec(), &decimal_schema.wire, options).map_err(invalid)?;
    for page in pages {
        let (normalized, _charges) = normalize_stream_slices(page, memory)?;
        writer.write(&normalized).map_err(invalid)?;
    }
    writer.finish().map_err(invalid)?;
    let mut bytes = writer.into_inner().map_err(invalid)?;
    patch_schema_frame(bytes.get_mut(prefix.len()..).unwrap_or_default(), &decimal_schema)?;
    Ok(bytes)
}

pub enum UncompressedBuffer<'bytes, 'spans> {
    Slice(&'bytes [u8]),
    Spans { length: usize, spans: &'spans mut dyn Iterator<Item = &'bytes [u8]> },
}

impl UncompressedBuffer<'_, '_> {
    fn len(&self) -> usize {
        match self {
            Self::Slice(bytes) => bytes.len(),
            Self::Spans { length, .. } => *length,
        }
    }
}

fn build_uncompressed_batch_message(
    rows: usize,
    node_lengths: &[usize],
    buffers: &[UncompressedBuffer<'_, '_>],
) -> std::result::Result<EncodedData, ArrowError> {
    const ALIGNMENT: usize = 64;
    let length_error = || ArrowError::InvalidArgumentError("Arrow IPC length exceeds the format".into());
    let ipc_length = |length: usize| i64::try_from(length).map_err(|_| length_error());
    let nodes = node_lengths.iter().map(|&len| Ok(rtdb_arrow_ipc::FieldNode::new(ipc_length(len)?, 0)))
        .collect::<std::result::Result<Vec<_>, ArrowError>>()?;
    let mut body_length = 0;
    let descriptors = buffers.iter().map(|buffer| {
        let (length, next) = placed_buffer(body_length, buffer.len(), ALIGNMENT).ok_or_else(length_error)?;
        Ok(rtdb_arrow_ipc::Buffer::new(std::mem::replace(&mut body_length, next), length))
    }).collect::<std::result::Result<Vec<_>, ArrowError>>()?;

    // Immutable-object retries require the FlatBuffer bytes produced by Arrow's native StreamWriter.
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let descriptors = builder.create_vector(&descriptors);
    let nodes = builder.create_vector(&nodes);
    let mut batch = rtdb_arrow_ipc::RecordBatchBuilder::new(&mut builder);
    batch.add_length(ipc_length(rows)?);
    batch.add_nodes(nodes);
    batch.add_buffers(descriptors);
    let batch = batch.finish();
    let mut message = rtdb_arrow_ipc::MessageBuilder::new(&mut builder);
    message.add_version(rtdb_arrow_ipc::MetadataVersion::V5);
    message.add_header_type(rtdb_arrow_ipc::MessageHeader::RecordBatch);
    message.add_bodyLength(body_length);
    message.add_header(batch.as_union_value());
    let message = message.finish();
    builder.finish(message, None);
    Ok(EncodedData { ipc_message: builder.finished_data().to_vec(), arrow_data: Vec::new() })
}

fn write_uncompressed_buffer(
    output: &mut impl Write,
    buffer: &mut UncompressedBuffer<'_, '_>,
) -> std::result::Result<(), ArrowError> {
    let length = buffer.len();
    match buffer {
        UncompressedBuffer::Slice(bytes) => output.write_all(bytes)?,
        UncompressedBuffer::Spans { spans, .. } => {
            let mut remaining = length;
            for bytes in spans {
                remaining = write_step::uncompressed_span_remaining(remaining, bytes.len()).ok_or_else(|| {
                    ArrowError::InvalidArgumentError("Arrow IPC buffer spans exceed the declared length".into())
                })?;
                output.write_all(bytes)?;
            }
            if !write_step::uncompressed_spans_complete(remaining) {
                return Err(ArrowError::InvalidArgumentError("Arrow IPC buffer spans fall short of the declared length".into()));
            }
        }
    }
    output.write_all(zeros(write_step::alignment_padding_64(length)))?;
    Ok(())
}

/// Writes one null-free, dictionary-free batch as a native Arrow V5 stream with 64-byte alignment.
/// Decimal fields use their full signed IPC precision and scale.
/// Supply node lengths in field traversal order and logical buffers in IPC order, including empty validity slots.
/// A logical buffer's spans must total its declared length and share one padding boundary.
/// The sink can contain an incomplete stream on error and the caller owns flushing.
pub fn write_uncompressed_stream_from_buffers(
    mut output: impl Write, schema: &Schema, rows: usize, node_lengths: &[usize], buffers: &mut [UncompressedBuffer<'_, '_>],
) -> std::result::Result<(), ArrowError> {
    let options = IpcWriteOptions::try_new(64, false, rtdb_arrow_ipc::MetadataVersion::V5)?;
    let batch_metadata = build_uncompressed_batch_message(rows, node_lengths, buffers)?;
    let schema = encode_schema_message(schema, &mut DictionaryTracker::new(false), &options)
        .map_err(|error| ArrowError::InvalidArgumentError(error.to_string()))?;
    write_message(&mut output, schema, &options)?;
    write_message(&mut output, batch_metadata, &options)?;
    for buffer in buffers {
        write_uncompressed_buffer(&mut output, buffer)?;
    }
    output.write_all(&rtdb_columnar::ipc::framing::END_OF_STREAM)?;
    Ok(())
}

/// Writes pages without buffering the complete stream in canonical RTDB Arrow V5 framing; the
/// sink owns and enforces its allocation bound. The caller reserves schema translation and initial
/// encoded schema frame through this call. A page with different native field metadata is rejected
/// before encoding; the sink may already contain a valid prefix. The copies that clear a page are paid from
/// `memory`, one page at a time.
pub fn write_stream_to<'a, W: Write>(
    schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, sink: W, memory: &Arc<MemoryBudget>,
) -> Result<W> {
    if matches!(write_step::stream_writer_mode(canonical::supports(schema)), write_step::StreamWriterMode::Canonical) {
        return canonical::write_stream(schema, pages, memory, sink);
    }
    let decimal_schema = Arc::new(crate::ipc_decimal::DecimalSchema::new(schema)?);
    let output = FirstSchemaWriter {
        inner: sink,
        schema: Arc::clone(&decimal_schema),
        pending: Vec::new(),
        expected: None,
        complete: false,
    };
    let mut writer = StreamWriter::try_new_with_options(output, &decimal_schema.wire, write_options()?).map_err(invalid)?;
    for page in pages {
        decimal_schema.validate_batch(page)?;
        let (normalized, _charges) = normalize_stream_slices(page, memory)?;
        writer.write(&normalized).map_err(invalid)?;
    }
    writer.finish().map_err(invalid)?;
    let output = writer.into_inner().map_err(invalid)?;
    if !output.complete {
        return Err(invalid("Arrow stream ended before its schema"));
    }
    Ok(output.inner)
}

pub fn write_schema_message(schema: &Schema) -> Result<Vec<u8>> {
    write_schema_message_with_options(schema, &write_options()?)
}

/// Encodes a framed schema using the caller's Arrow alignment and legacy framing options.
/// The caller reserves codec scratch and retains the returned bytes' allocation charge.
pub fn write_schema_message_with_options(schema: &Schema, options: &IpcWriteOptions) -> Result<Vec<u8>> {
    let encoded = encode_schema_message(schema, &mut DictionaryTracker::new(true), options)?;
    let mut bytes = Vec::new();
    write_message(&mut bytes, encoded, options).map_err(invalid)?;
    Ok(bytes)
}

/// Encodes an unframed schema using the caller's Arrow metadata version.
/// The caller reserves codec scratch and retains the returned bytes' allocation charge.
pub fn write_schema_header_with_options(schema: &Schema, options: &IpcWriteOptions) -> Result<Vec<u8>> {
    Ok(encode_schema_message(schema, &mut DictionaryTracker::new(true), options)?.ipc_message)
}

/// Encodes an unframed schema with signed decimal parameters and assigns IDs in the stream's dictionary tracker.
/// The caller reserves codec scratch and retains the returned bytes' allocation charge.
pub fn encode_schema_message(schema: &Schema, tracker: &mut DictionaryTracker, options: &IpcWriteOptions) -> Result<EncodedData> {
    let decimal_schema = crate::ipc_decimal::DecimalSchema::new(schema)?;
    let mut encoded = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(&decimal_schema.wire, tracker, options);
    decimal_schema.patch_message(&mut encoded.ipc_message)?;
    Ok(encoded)
}

fn patch_schema_frame(bytes: &mut [u8], schema: &crate::ipc_decimal::DecimalSchema) -> Result<()> {
    let truncated = "Arrow schema frame is truncated";
    let place = metadata_place(bytes, 0).map_err(|fault| message_fault(fault, truncated))?;
    schema.patch_message(bytes.get_mut(place).ok_or_else(|| invalid(truncated))?)
}
struct FirstSchemaWriter<W> { inner: W, schema: Arc<crate::ipc_decimal::DecimalSchema>, pending: Vec<u8>, expected: Option<usize>, complete: bool }
impl<W: Write> FirstSchemaWriter<W> {
    fn flush_if_ready(&mut self) -> std::io::Result<()> {
        if self.expected == Some(self.pending.len()) {
            patch_schema_frame(&mut self.pending, &self.schema).map_err(std::io::Error::other)?;
            self.inner.write_all(&self.pending)?;
            self.pending.clear();
            self.complete = true;
        }
        Ok(())
    }

    fn advance_schema_buffer(&mut self, target: usize) -> std::io::Result<()> {
        match write_step::schema_frame_progress(self.pending.len(), target, self.expected) {
            write_step::SchemaFrameProgress::NeedMore => Ok(()),
            write_step::SchemaFrameProgress::ParseHeader => {
                let place = stated_metadata(&self.pending, 0)
                    .map_err(|fault| std::io::Error::other(message_fault(fault, "Arrow schema frame is truncated")))?;
                if place.end < self.pending.len() {
                    return Err(std::io::Error::other("Invalid Arrow schema frame"));
                }
                self.expected = Some(place.end);
                self.flush_if_ready()
            }
            write_step::SchemaFrameProgress::Ready => self.flush_if_ready(),
        }
    }
}
impl<W: Write> Write for FirstSchemaWriter<W> {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let length = bytes.len();
        while !bytes.is_empty() {
            if self.complete { self.inner.write_all(bytes)?; break; }
            let target = write_step::schema_frame_target(self.expected);
            let count = write_step::schema_frame_take(target, self.pending.len(), bytes.len());
            let (head, rest) = bytes.split_at(count);
            self.pending.extend_from_slice(head);
            bytes = rest;
            self.advance_schema_buffer(target)?;
        }
        Ok(length)
    }
    fn flush(&mut self) -> std::io::Result<()> { self.inner.flush() }
}
fn write_options() -> Result<IpcWriteOptions> {
    IpcWriteOptions::try_new(STREAM_ALIGNMENT, false, rtdb_arrow_ipc::MetadataVersion::V5).map_err(invalid)
}

