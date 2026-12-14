//! Arrow IPC file, stream, and schema message writers.

use std::io::{BufWriter, Cursor, Seek, SeekFrom, Write};
use std::ops::Range;
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_ipc::writer::{
    CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions,
    StreamWriter, write_message,
};
use arrow_schema::{ArrowError, DataType, Schema, SchemaRef};
use bytes::Bytes;
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedColumn;
use rtdb_columnar::ipc::schema_translation_bound;
use rtdb_seal::layout::Paging;
use rtdb_value::error::{Anomaly, Result};

use super::{
    STREAM_ALIGNMENT,
    admission::{
        allocation_add, allocation_mul, dictionary_count, inspection_i32,
        retained_stream_schema_bound,
    },
    canonical, decoded_schema::normalize_stream_slices, invalid,
    read::{ArrowFile, PageProjection, block_bound},
};

pub fn write_file(schema: &Schema, pages: &[RecordBatch]) -> Result<Vec<u8>> {
    write_file_pages(schema, pages)
}

pub fn write_file_pages<'a>(schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>) -> Result<Vec<u8>> {
    write_file_pages_to(schema, pages, Vec::new())
}

pub(crate) fn write_file_pages_to<'a, W: Write>(schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, sink: W) -> Result<W> {
    let mut writer = CanonicalFile::new(sink, schema)?;
    for page in pages { writer.write(page)?; }
    writer.finish()
}

/// `page` encoded as one record-batch block of exactly the given metadata and body lengths, padded with zeros, so that
/// it stands in for a block of those lengths in a file whose footer stays as written; refused where it outgrows either.
pub fn encode_padded_page(schema: &Schema, page: &RecordBatch, metadata_length: i32, body_length: i64) -> Result<Vec<u8>> {
    canonical::encode_padded_record_batch(schema, page, metadata_length, body_length)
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

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SplitBuffer {
    pub source_offset: u64,
    pub scan_offset: u64,
    pub length: u64,
}

pub struct SplitEventFile {
    pub columns: Vec<String>,
    pub scan: Bytes,
    pub remainder: Bytes,
    pub buffers: Vec<SplitBuffer>,
    _memory: Arc<MemoryReservation>,
}

/// Returns a narrow Arrow view and the bytes needed to reconstruct the source exactly.
/// Returns `None` if the file cannot share buffers with a substantially smaller view.
pub fn split_event_file(source: Bytes, required_columns: &[&str], memory: &Arc<MemoryBudget>) -> Result<Option<SplitEventFile>> {
    if source.len() < 128 * 1024 { return Ok(None); }
    let limit = source.len() / 2;
    let file = ArrowFile::from_reader(Cursor::new(source.clone()), None)?;
    let schema = file.schema();
    let Ok(operation) = schema.field_with_name("op") else { return Ok(None); };
    let DataType::Union(legs, arrow_schema::UnionMode::Dense) = operation.data_type() else { return Ok(None); };
    let Some(fields) = legs.iter().find_map(|(_, field)| match field.data_type() {
        DataType::Struct(fields) if field.name() == "put" => Some(fields),
        _ => None,
    }) else { return Ok(None); };
    let mut columns = fields.iter()
        .filter(|field| required_columns.contains(&field.name().as_str()) || is_narrow_field(field.data_type()))
        .map(|field| field.name().clone()).collect::<Vec<_>>();
    if columns.len() == fields.len() { return Ok(None); }
    columns.sort_unstable();
    let mut output = ArrowFileBuffer::new(memory)?;
    let mut buffers: Vec<SplitBuffer> = Vec::new();
    let mut retained = memory.reserve(0)?;
    let mut source_end = 0u64;
    let plan_page = |page| -> Result<_> {
        let metadata = file.pages.page_metadata_range(page)?;
        let selection = PageProjection::PutColumns(&columns);
        let metadata = source.get(metadata.start as usize..metadata.end as usize).ok_or_else(|| invalid("Record metadata exceeds its file"))?;
        Ok(file.pages.plan_projected_page(page, metadata, selection, memory)?.map(|plan| (plan, metadata.len())))
    };
    if file.page_count() == 0 { return Ok(None); }
    let Some(first) = plan_page(0)? else { return Ok(None); };
    let mut writer = ArrowFileEncoder::new(&mut output, first.0.schema(), memory)?;
    let plans = std::iter::once(Ok(Some(first))).chain((1..file.page_count()).map(plan_page));
    for plan in plans {
        let Some((plan, metadata_length)) = plan? else {
            return Ok(None);
        };
        let _scratch = memory.reserve(plan.body_length().saturating_add(metadata_length).saturating_add(4096))?;
        let mut frame = Vec::new();
        let metadata_length = plan.write_frame(&source, &mut frame)?;
        let scan_body = writer.file.writer.position() + metadata_length as u64;
        if scan_body.saturating_add(plan.body_length() as u64) > limit as u64 { return Ok(None); }
        let bound = allocation_mul(allocation_add(buffers.len(), plan.placements().len())?, size_of::<SplitBuffer>() * 4)?;
        let bound = bound.max(retained.bytes());
        Arc::get_mut(&mut retained).expect("Split owns its buffer inventory").grow_to(bound)?;
        for (range, offset) in plan.placements() {
            if range.start < source_end { return Ok(None); }
            let scan_offset = scan_body + *offset as u64;
            let length = range.end - range.start;
            if let Some(previous) = buffers.last()
                && scan_offset.saturating_sub(previous.scan_offset + previous.length) > range.start - source_end
            {
                return Ok(None);
            }
            if let Some(previous) = buffers.last_mut()
                && source_end == range.start && previous.scan_offset + previous.length == scan_offset
            {
                previous.length += length;
            } else {
                buffers.push(SplitBuffer { source_offset: range.start, scan_offset, length });
            }
            source_end = range.end;
        }
        writer.reserve_block()?;
        writer.file.writer.write_prepared(plan.schema(), &frame, i32::try_from(metadata_length).map_err(invalid)?,
            i64::try_from(plan.body_length()).map_err(invalid)?)?;
    }
    writer.finish()?;
    let (scan, ()) = output.finish(Ok(()))?;
    if scan.len() > limit || buffers.is_empty() { return Ok(None); }
    let mut remainder = ArrowFileBuffer::new(memory)?;
    let mut end = 0;
    for buffer in &buffers {
        let start = buffer.source_offset as usize;
        remainder.extend(&source[end..start])?;
        end = start + buffer.length as usize;
    }
    remainder.extend(&source[end..])?;
    let (remainder, ()) = remainder.finish(Ok(()))?;
    Ok(Some(SplitEventFile { columns, scan, remainder, buffers, _memory: retained }))
}

fn is_narrow_field(data_type: &DataType) -> bool {
    match data_type {
        DataType::Null | DataType::Boolean => true,
        DataType::FixedSizeBinary(width) => *width <= 32,
        DataType::Union(fields, _) => fields.iter().all(|(_, field)| is_narrow_field(field.data_type())),
        DataType::RunEndEncoded(_, field) => is_narrow_field(field.data_type()),
        other => other.primitive_width().is_some_and(|width| width <= 16),
    }
}

/// An IPC sink whose encoded bytes keep their memory admission when shared with storage.
pub struct ArrowFileBuffer {
    bytes: Vec<u8>,
    reservation: Arc<MemoryReservation>,
    failure: Option<Anomaly>,
}

impl ArrowFileBuffer {
    pub fn new(memory: &Arc<MemoryBudget>) -> Result<Self> {
        Ok(Self { bytes: Vec::new(), reservation: memory.reserve(0)?, failure: None })
    }

    pub fn finish<T>(self, result: Result<T>) -> Result<(bytes::Bytes, T)> {
        if let Some(error) = &self.failure { return Err(error.clone()); }
        let value = result?;
        Ok((bytes::Bytes::from_owner(self), value))
    }

    fn extend(&mut self, bytes: &[u8]) -> Result<()> {
        let end = allocation_add(self.bytes.len(), bytes.len())?;
        if end > self.bytes.capacity() {
            let capacity = end.max(self.bytes.capacity().saturating_mul(2)).max(4096);
            let reservation = Arc::get_mut(&mut self.reservation).expect("IPC sink owns its reservation");
            reservation.grow_to(capacity)?;
            self.bytes.try_reserve_exact(capacity - self.bytes.len()).map_err(invalid)?;
        }
        self.bytes.extend_from_slice(bytes);
        Ok(())
    }
}

impl AsRef<[u8]> for ArrowFileBuffer {
    fn as_ref(&self) -> &[u8] { &self.bytes }
}

impl Write for ArrowFileBuffer {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        match self.extend(bytes) {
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
        let scratch = allocation_add(schema_charge.bytes(), allocation_mul(page.get_array_memory_size(), 4)?)?;
        let _scratch = memory.reserve(scratch)?;
        let mut frame = ArrowFileBuffer::new(memory)?;
        let encoded = canonical::encode_record_batch(&schema, page, &mut frame);
        let (frame, (metadata_length, body_length)) = frame.finish(encoded)?;
        Ok(Self { schema, metadata_length, body_length, frame, _schema: schema_charge })
    }
}

impl<W: Write> ArrowFileEncoder<W> {
    pub fn new(sink: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let grant = memory.reserve(schema_translation_bound(schema)?)?;
        let per_page = allocation_mul(allocation_add(dictionary_count(schema)?, 1)?, 512)?;
        let blocks = memory.reserve(0)?;
        let file = CanonicalFile::new(sink, schema)?;
        Ok(Self { file, schema: grant, blocks, per_page })
    }

    pub fn write(&mut self, page: &RecordBatch) -> Result<()> {
        let scratch = allocation_add(self.schema.bytes(), allocation_mul(page.get_array_memory_size(), 4)?)?;
        let _scratch = self.schema.budget().reserve(scratch)?;
        self.reserve_block()?;
        self.file.write(page)
    }

    pub fn write_prepared(&mut self, page: &PreparedArrowPage) -> Result<()> {
        self.reserve_block()?;
        self.file.writer.write_prepared(&page.schema, &page.frame, page.metadata_length, page.body_length)
    }

    fn reserve_block(&mut self) -> Result<()> {
        let retained = allocation_add(self.blocks.bytes(), self.per_page)?;
        Arc::get_mut(&mut self.blocks).expect("Encoder owns its footer blocks").grow_to(retained)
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
    fn write(&mut self, page: &RecordBatch) -> Result<()> {
        self.validate_batch(page)?;
        self.writer.write_batch(page)
    }
    fn sink(&mut self) -> &mut W { self.writer.sink() }
    fn finish(self) -> Result<W> { self.writer.finish() }
}

pub struct ArrowFileWriter<W: Write> { writer: CanonicalFile<LimitedFile<W>>, allocation: WriterAllocation }

enum WriterAllocation {
    CallerReserved,
    Owned { memory: Arc<MemoryBudget>, _schema: Arc<MemoryReservation>, blocks: Vec<Arc<MemoryReservation>>, block_bound: usize },
}

struct LimitedFile<W: Write> {
    file: BufWriter<W>,
    _buffer: Option<Arc<MemoryReservation>>,
    position: u64,
    limit: u64,
    sha256: Option<sha2::Sha256>,
    page_sha256: Option<sha2::Sha256>,
}

impl<W: Write> Write for LimitedFile<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self.position.checked_add(bytes.len() as u64).is_none_or(|position| position > self.limit) {
            return Err(std::io::Error::other("Arrow output byte limit exceeded"));
        }
        let count = self.file.write(bytes)?;
        self.position += count as u64;
        if let Some(hash) = &mut self.sha256 {
            sha2::Digest::update(hash, &bytes[..count]);
        }
        if let Some(hash) = &mut self.page_sha256 {
            sha2::Digest::update(hash, &bytes[..count]);
        }
        Ok(count)
    }
    fn flush(&mut self) -> std::io::Result<()> { self.file.flush() }
}

impl<W: Write + Seek> ArrowFileWriter<W> {
    /// The file must be empty and positioned at offset zero.
    /// The caller reserves schema translation, Arrow encoding and footer scratch through `finish`.
    pub fn new(file: W, schema: &Schema) -> Result<Self> {
        Self::new_bounded(file, schema, u64::MAX)
    }

    /// Rejects a write before the file would exceed `byte_limit`, including its footer.
    /// The caller reserves schema translation, Arrow encoding and footer scratch through `finish`.
    pub fn new_bounded(file: W, schema: &Schema, byte_limit: u64) -> Result<Self> {
        Self::new_sink(Self::check_empty(file)?, schema, byte_limit, None, None)
    }

    /// Reserves schema translation, block inventory and footer copies for this writer's lifetime.
    /// The file must be empty at offset zero; callers separately reserve each page's encoding scratch.
    pub fn new_reserved(file: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_bounded_reserved(file, schema, u64::MAX, memory)
    }

    /// Buffers small IPC writes under a memory reservation until the file is finished.
    pub fn new_buffered_reserved(file: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_funded_sink(Self::check_empty(file)?, schema, u64::MAX, memory, None, Some(memory.reserve(64 * 1024)?))
    }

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
        if file.stream_position().map_err(invalid)? != 0 || file.seek(SeekFrom::End(0)).map_err(invalid)? != 0 {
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

    fn new_sink(
        file: W, schema: &Schema, limit: u64, sha256: Option<sha2::Sha256>,
        buffer: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let capacity = buffer.as_ref().map_or(0, |buffer| buffer.bytes());
        let file = BufWriter::with_capacity(capacity, file);
        let writer = CanonicalFile::new(LimitedFile { file, _buffer: buffer, position: 0, limit, sha256, page_sha256: None }, schema)?;
        Ok(Self { writer, allocation: WriterAllocation::CallerReserved })
    }

    fn new_funded_sink(
        file: W, schema: &Schema, byte_limit: u64, memory: &Arc<MemoryBudget>,
        sha256: Option<sha2::Sha256>, buffer: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let reservation = memory.reserve(schema_translation_bound(schema)?)?;
        let block_bound = allocation_mul(allocation_add(dictionary_count(schema)?, 1)?, 512)?;
        let mut writer = Self::new_sink(file, schema, byte_limit, sha256, buffer)?;
        writer.allocation = WriterAllocation::Owned { memory: Arc::clone(memory), _schema: reservation, blocks: Vec::new(), block_bound };
        Ok(writer)
    }

    pub fn bytes_written(&mut self) -> u64 { self.writer.sink().position }

    /// The owner may lower the remaining allowance between writes; already-written bytes must still fit.
    pub fn set_byte_limit(&mut self, byte_limit: u64) -> Result<()> {
        let sink = self.writer.sink();
        if sink.position > byte_limit { return Err(invalid("Arrow output already exceeds the requested byte limit")); }
        sink.limit = byte_limit;
        Ok(())
    }

    pub fn write(&mut self, page: &RecordBatch) -> Result<()> {
        self.write_page(page)
    }

    /// Returns the exact file range and digest of a dictionary-free record page.
    pub fn write_hashed_page(&mut self, page: &RecordBatch) -> Result<(Range<u64>, [u8; 32])> {
        if dictionary_count(page.schema_ref())? != 0 {
            return Err(invalid("Arrow page hashing requires a dictionary-free schema"));
        }
        let sink = self.writer.sink();
        let start = sink.position;
        sink.page_sha256 = Some(sha2::Digest::new());
        let written = self.write(page);
        let sink = self.writer.sink();
        let hash = sink.page_sha256.take().expect("page hashing is active");
        written?;
        Ok((start..sink.position, sha2::Digest::finalize(hash).into()))
    }

    /// Writes a compact event page, charging IPC scratch through the write.
    pub fn write_event_page(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let bound = page.columns().iter().try_fold(schema_translation_bound(page.schema_ref())?, |bytes, column| {
            allocation_add(bytes, allocation_mul(column.get_array_memory_size(), 4)?)
        })?;
        let _encoding = memory.reserve(bound)?;
        self.write_page(page)
    }

    fn write_page(&mut self, page: &RecordBatch) -> Result<()> {
        self.writer.validate_batch(page)?;
        let block = match &self.allocation {
            WriterAllocation::CallerReserved => None,
            WriterAllocation::Owned { memory, block_bound, .. } => Some(memory.reserve(*block_bound)?),
        };
        self.writer.write(page)?;
        if let (WriterAllocation::Owned { blocks, .. }, Some(block)) = (&mut self.allocation, block) {
            blocks.push(block);
        }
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
        let _footer = match &self.allocation {
            WriterAllocation::CallerReserved => None,
            WriterAllocation::Owned { memory, _schema, blocks, block_bound } => Some(memory.reserve(allocation_add(_schema.bytes(), allocation_mul(blocks.len(), *block_bound)?)?)?),
        };
        self.writer.finish()
    }
}

pub fn write_stream(schema: &Schema, pages: &[RecordBatch]) -> Result<Vec<u8>> {
    write_stream_to(schema, pages, Vec::new())
}

/// Prepares the schema frame for independently encoded single-row stream messages.
/// The caller reserves codec scratch and accounts for the retained frames.
pub struct RowStreamEncoder {
    schema: SchemaRef,
    schema_frame: Vec<u8>,
    dictionaries: usize,
    options: IpcWriteOptions,
}

/// Detached dictionary and record messages for one row of a V5 stream with 8-byte alignment.
pub struct PreparedStreamRow {
    dictionaries: Box<[EncodedData]>,
    record: EncodedData,
    framed_len: usize,
}

impl PreparedStreamRow {
    pub fn framed_len(&self) -> usize {
        self.framed_len
    }

    /// Appends the messages without allocating an intermediate framed copy of their bodies.
    pub fn append_to(&self, bytes: &mut Vec<u8>) {
        for message in self.dictionaries.iter().chain(std::iter::once(&self.record)) {
            append_encapsulated(bytes, &message.ipc_message, &message.arrow_data);
        }
    }
}

impl RowStreamEncoder {
    pub fn new(schema: &SchemaRef) -> Result<Self> {
        let options = write_options()?;
        let decimal_schema = crate::ipc_decimal::DecimalSchema::new(schema)?;
        let mut tracker = DictionaryTracker::new(false);
        let mut message = IpcDataGenerator::default().schema_to_bytes_with_dictionary_tracker(
            &decimal_schema.wire,
            &mut tracker,
            &options,
        );
        decimal_schema.patch_message(&mut message.ipc_message)?;
        let mut bytes = Vec::new();
        write_message(&mut bytes, message, &options).map_err(invalid)?;
        Ok(Self {
            schema: Arc::clone(schema),
            schema_frame: bytes,
            dictionaries: tracker.dict_id().len(),
            options,
        })
    }

    pub fn schema_frame(&self) -> &[u8] {
        &self.schema_frame
    }

    /// Borrows the input schema supplied to `new`.
    pub fn schema_ref(&self) -> &SchemaRef {
        &self.schema
    }

    /// Bounds the retained schema and its wire frame, including the encoder's inline storage.
    pub fn retained_bytes(&self) -> Result<usize> {
        let schema = retained_stream_schema_bound(&self.schema)?;
        let frame = allocation_add(schema, self.schema_frame.capacity())?;
        allocation_add(std::mem::size_of::<Self>(), frame)
    }

    pub fn has_dictionaries(&self) -> bool {
        self.dictionaries != 0
    }

    /// Encodes a row's dictionary and record frames. A complete stream also needs its schema and end marker.
    pub fn encode(&self, row: &RecordBatch) -> Result<Vec<u8>> {
        let row = self.prepare(row)?;
        let mut bytes = Vec::with_capacity(row.framed_len());
        row.append_to(&mut bytes);
        Ok(bytes)
    }

    /// Validates framing and measures the exact wire length while encoding the candidate row.
    pub fn prepare(&self, row: &RecordBatch) -> Result<PreparedStreamRow> {
        let (dictionaries, record) = self.messages(row)?;
        let framed_len = dictionaries
            .iter()
            .chain(std::iter::once(&record))
            .try_fold(0, |len, message| {
                if !message.arrow_data.len().is_multiple_of(STREAM_ALIGNMENT) {
                    return Err(invalid(ArrowError::MemoryError("Arrow data not aligned".into())));
                }
                allocation_add(len, encapsulated_len(&message.ipc_message, &message.arrow_data)?)
            })?;
        Ok(PreparedStreamRow {
            dictionaries: dictionaries.into_boxed_slice(),
            record,
            framed_len,
        })
    }

    fn messages(&self, row: &RecordBatch) -> Result<(Vec<EncodedData>, EncodedData)> {
        if row.num_rows() != 1 || row.schema_ref() != &self.schema {
            return Err(invalid("Arrow row differs from its declared stream schema or row count"));
        }
        encode_stream_batch(row, self.dictionaries, &self.options, &mut CompressionContext::default())
    }
}

/// Encodes a batch independently, with dictionary IDs assigned by its stream schema.
pub(super) fn encode_stream_batch(
    batch: &RecordBatch,
    dictionary_count: usize,
    options: &IpcWriteOptions,
    compression: &mut CompressionContext,
) -> Result<(Vec<EncodedData>, EncodedData)> {
    let mut tracker = DictionaryTracker::new(false);
    for _ in 0..dictionary_count {
        tracker.next_dict_id();
    }
    encode_tracked_stream_batch(batch, &mut tracker, options, compression, invalid)
}

pub(super) fn encode_tracked_stream_batch(
    batch: &RecordBatch,
    tracker: &mut DictionaryTracker,
    options: &IpcWriteOptions,
    compression: &mut CompressionContext,
    map_arrow_error: impl FnOnce(ArrowError) -> Anomaly,
) -> Result<(Vec<EncodedData>, EncodedData)> {
    let normalized = normalize_stream_slices(batch)?;
    IpcDataGenerator::default()
        .encode(&normalized, tracker, options, compression)
        .map_err(map_arrow_error)
}

fn encapsulated_len(metadata: &[u8], body: &[u8]) -> Result<usize> {
    let padded = allocation_add(metadata.len(), STREAM_ALIGNMENT - 1)? & !(STREAM_ALIGNMENT - 1);
    i32::try_from(padded).map_err(|_| invalid("Arrow IPC metadata exceeds its length field"))?;
    allocation_add(allocation_add(8, padded)?, body.len())
}

fn append_encapsulated(output: &mut Vec<u8>, metadata: &[u8], body: &[u8]) {
    let padded = metadata.len().next_multiple_of(STREAM_ALIGNMENT);
    output.extend_from_slice(&[0xff; 4]);
    output.extend_from_slice(&(padded as i32).to_le_bytes());
    output.extend_from_slice(metadata);
    output.extend_from_slice(&[0; STREAM_ALIGNMENT][..padded - metadata.len()]);
    output.extend_from_slice(body);
}

/// Writes one funded V5 IPC stream message with its continuation marker and eight-byte metadata alignment.
pub fn encapsulate(metadata: &[u8], body: &[u8], memory: &Arc<MemoryBudget>) -> Result<Bytes> {
    let length = encapsulated_len(metadata, body)?;
    let reservation = memory.reserve(length)?;
    let mut output = Vec::with_capacity(length);
    append_encapsulated(&mut output, metadata, body);
    Ok(super::funded::RetainedBytes::with_reservation(output, reservation)?.into_bytes())
}

/// Encodes a standard Arrow stream, retaining the caller's alignment and end-marker convention.
/// The caller reserves schema translation and encoding scratch, and retains the returned bytes' allocation charge.
pub fn write_arrow_stream(schema: &Schema, pages: &[RecordBatch], options: IpcWriteOptions) -> Result<Vec<u8>> {
    write_prefixed_arrow_stream(schema, pages, options, &[])
}

/// Encodes the IPC stream into the same allocation as its transport prefix.
pub fn write_prefixed_arrow_stream(schema: &Schema, pages: &[RecordBatch], options: IpcWriteOptions, prefix: &[u8]) -> Result<Vec<u8>> {
    let decimal_schema = crate::ipc_decimal::DecimalSchema::new(schema)?;
    for page in pages { decimal_schema.validate_batch(page)?; }
    let mut writer = StreamWriter::try_new_with_options(prefix.to_vec(), &decimal_schema.wire, options).map_err(invalid)?;
    for page in pages {
        let normalized = normalize_stream_slices(page)?;
        writer.write(&normalized).map_err(invalid)?;
    }
    writer.finish().map_err(invalid)?;
    let mut bytes = writer.into_inner().map_err(invalid)?;
    patch_schema_frame(&mut bytes[prefix.len()..], &decimal_schema)?;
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

/// Writes one null-free, dictionary-free batch as a native Arrow V5 stream with 64-byte alignment.
/// Decimal fields use their full signed IPC precision and scale.
/// Supply node lengths in field traversal order and logical buffers in IPC order, including empty validity slots.
/// A logical buffer's spans must total its declared length and share one padding boundary.
/// The sink can contain an incomplete stream on error and the caller owns flushing.
pub fn write_uncompressed_stream_from_buffers(
    mut output: impl Write, schema: &Schema, rows: usize, node_lengths: &[usize], buffers: &mut [UncompressedBuffer<'_, '_>],
) -> std::result::Result<(), ArrowError> {
    const ALIGNMENT: usize = 64;
    const PADDING: [u8; ALIGNMENT] = [0; ALIGNMENT];
    let length_error = || ArrowError::InvalidArgumentError("Arrow IPC length exceeds the format".into());
    let ipc_length = |length: usize| i64::try_from(length).map_err(|_| length_error());
    let options = IpcWriteOptions::try_new(ALIGNMENT, false, arrow_ipc::MetadataVersion::V5)?;
    let nodes = node_lengths.iter().map(|&len| Ok(arrow_ipc::FieldNode::new(ipc_length(len)?, 0)))
        .collect::<std::result::Result<Vec<_>, ArrowError>>()?;
    let mut body_length = 0usize;
    let descriptors = buffers.iter().map(|buffer| {
        let length = buffer.len();
        let descriptor = arrow_ipc::Buffer::new(ipc_length(body_length)?, ipc_length(length)?);
        let padded_length = length.checked_next_multiple_of(ALIGNMENT).ok_or_else(length_error)?;
        body_length = body_length.checked_add(padded_length).ok_or_else(length_error)?;
        Ok(descriptor)
    }).collect::<std::result::Result<Vec<_>, ArrowError>>()?;

    // Immutable-object retries require the FlatBuffer bytes produced by Arrow's native StreamWriter.
    let mut builder = flatbuffers::FlatBufferBuilder::new();
    let descriptors = builder.create_vector(&descriptors);
    let nodes = builder.create_vector(&nodes);
    let mut batch = arrow_ipc::RecordBatchBuilder::new(&mut builder);
    batch.add_length(ipc_length(rows)?);
    batch.add_nodes(nodes);
    batch.add_buffers(descriptors);
    let batch = batch.finish();
    let mut message = arrow_ipc::MessageBuilder::new(&mut builder);
    message.add_version(arrow_ipc::MetadataVersion::V5);
    message.add_header_type(arrow_ipc::MessageHeader::RecordBatch);
    message.add_bodyLength(ipc_length(body_length)?);
    message.add_header(batch.as_union_value());
    let message = message.finish();
    builder.finish(message, None);

    let schema = encode_schema_message(schema, &mut DictionaryTracker::new(false), &options)
        .map_err(|error| ArrowError::InvalidArgumentError(error.to_string()))?;
    write_message(&mut output, schema, &options)?;
    let batch_metadata = EncodedData { ipc_message: builder.finished_data().to_vec(), arrow_data: Vec::new() };
    write_message(&mut output, batch_metadata, &options)?;
    for buffer in buffers {
        let length = buffer.len();
        match buffer {
            UncompressedBuffer::Slice(bytes) => output.write_all(bytes)?,
            UncompressedBuffer::Spans { spans, .. } => {
                let mut remaining = length;
                for bytes in spans {
                    remaining = remaining.checked_sub(bytes.len()).ok_or_else(|| {
                        ArrowError::InvalidArgumentError("Arrow IPC buffer spans exceed the declared length".into())
                    })?;
                    output.write_all(bytes)?;
                }
                if remaining != 0 {
                    return Err(ArrowError::InvalidArgumentError("Arrow IPC buffer spans fall short of the declared length".into()));
                }
            }
        }
        output.write_all(&PADDING[..length.next_multiple_of(ALIGNMENT) - length])?;
    }
    output.write_all(&[0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0])?;
    Ok(())
}

/// Writes pages without buffering the complete stream in canonical RTDB Arrow V5 framing; the
/// sink owns and enforces its allocation bound. The caller reserves schema translation and initial
/// encoded schema frame through this call. A page with different native field metadata is rejected
/// before encoding; the sink may already contain a valid prefix.
pub fn write_stream_to<'a, W: Write>(schema: &Schema, pages: impl IntoIterator<Item = &'a RecordBatch>, sink: W) -> Result<W> {
    if canonical::supports(schema) {
        return canonical::write_stream(schema, pages, sink);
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
        let normalized = normalize_stream_slices(page)?;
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
    let mut position = 0; let mut length = inspection_i32(bytes, &mut position)?;
    if length == -1 { length = inspection_i32(bytes, &mut position)?; }
    let end = allocation_add(position, usize::try_from(length).map_err(invalid)?)?;
    schema.patch_message(bytes.get_mut(position..end).ok_or_else(|| invalid("Arrow schema frame is truncated"))?)
}
struct FirstSchemaWriter<W> { inner: W, schema: Arc<crate::ipc_decimal::DecimalSchema>, pending: Vec<u8>, expected: Option<usize>, complete: bool }
impl<W: Write> Write for FirstSchemaWriter<W> {
    fn write(&mut self, mut bytes: &[u8]) -> std::io::Result<usize> {
        let length = bytes.len();
        while !bytes.is_empty() {
            if self.complete { self.inner.write_all(bytes)?; break; }
            let target = self.expected.unwrap_or(8);
            let count = (target - self.pending.len()).min(bytes.len());
            self.pending.extend_from_slice(&bytes[..count]); bytes = &bytes[count..];
            if self.pending.len() == target {
                if self.expected.is_none() {
                    let mut position = 0;
                    let mut size = inspection_i32(&self.pending, &mut position).map_err(std::io::Error::other)?;
                    if size == -1 { size = inspection_i32(&self.pending, &mut position).map_err(std::io::Error::other)?; }
                    self.expected = Some(allocation_add(position, usize::try_from(size).map_err(std::io::Error::other)?).map_err(std::io::Error::other)?);
                    if self.expected.is_some_and(|end| end < self.pending.len()) { return Err(std::io::Error::other("Invalid Arrow schema frame")); }
                }
                if self.expected == Some(self.pending.len()) {
                    patch_schema_frame(&mut self.pending, &self.schema).map_err(std::io::Error::other)?;
                    self.inner.write_all(&self.pending)?; self.pending.clear(); self.complete = true;
                }
            }
        }
        Ok(length)
    }
    fn flush(&mut self) -> std::io::Result<()> { self.inner.flush() }
}
fn write_options() -> Result<IpcWriteOptions> {
    IpcWriteOptions::try_new(STREAM_ALIGNMENT, false, arrow_ipc::MetadataVersion::V5).map_err(invalid)
}

