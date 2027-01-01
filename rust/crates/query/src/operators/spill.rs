use std::mem::size_of;
use std::io::{BufWriter, Read, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow_array::{ArrayRef, RecordBatch};
use arrow_buffer::Buffer;
use rtdb_arrow_ipc::{
    MetadataVersion,
    reader::StreamDecoder,
    writer::{CompressionContext, DictionaryTracker, EncodedData, IpcDataGenerator, IpcWriteOptions, write_message},
};
use arrow_schema::{ArrowError, DataType, Field as ArrowField, SchemaRef};
use rtdb_columnar::{FundedAllocation, FundedBatch};
use rtdb_budget::{credit::{Credit, FundedVec, try_reserve}, memory::{MemoryBudget, MemoryReservation}};
use rtdb_ipc::RecordSpans;
use rtdb_scratch::{ScratchFile, ScratchReader, ScratchRegion, ScratchWriter};
use {rtdb_storage_encoding::logical::LogicalType, rtdb_value::error::Result};
#[cfg(test)]
use rtdb_value::error::{IncorrectKind, Kind, LimitKind};
use tokio_util::sync::CancellationToken;

use {rtdb_columnar::{Column, ColumnBatch, PageSpans, RowExpansion, SelectedColumn, SelectedRows, StoredVector, gather_column_cells, nested_layout, size_error}, rtdb_ipc::fragment::FragmentBytes, rtdb_format::{ decode_batches, encode_batch}, super::with_borrowed_record};
use super::invalid;
use super::spill_frames::{self, Extent};
use super::spill_step::{self, ReassembleStart, SpillPageMarker};

const IPC_ALIGNMENT: usize = 64;

/// A query's spill files, always sealed under a process-only ephemeral key via [`ScratchRegion`].
pub struct SpillRegion {
    runtime: Arc<dyn bijection_effects::Monotonic>,
    scratch: Arc<ScratchRegion>,
}

impl SpillRegion {
    pub fn new(entropy: &dyn bijection_effects::Entropy, parent: &std::path::Path, runtime: Arc<dyn bijection_effects::Monotonic>, limit: u64) -> Result<Self> {
        Ok(Self { runtime, scratch: ScratchRegion::new(entropy, parent, limit).map_err(io_error)? })
    }

    pub fn retained_bytes(&self) -> u64 { self.scratch.retained_bytes() }
    pub fn peak_bytes(&self) -> u64 { self.scratch.peak_bytes() }

    pub async fn create(self: &Arc<Self>, memory: &Arc<MemoryBudget>) -> Result<SpillWriter> {
        let region = Arc::clone(self);
        let memory = Arc::clone(memory);
        blocking(self.runtime.as_ref(), move || region.create_blocking(&memory)).await.map(|writer| SpillWriter(Some(writer)))
    }

    fn create_blocking(self: &Arc<Self>, memory: &Arc<MemoryBudget>) -> Result<BlockingWriter> {
        let manifest_charge = memory.reserve(512)?;
        let writer = self.scratch.create().map_err(io_error)?;
        Ok(BlockingWriter {
            file: BufWriter::with_capacity(WRITER_BUFFER_BYTES, writer),
            run: Arc::new(()),
            frame_ends: FundedVec::new_in(Credit::with_chunk(memory, 0).allocator()),
            manifest_charge,
            failure: None,
            region: Arc::clone(self),
        })
    }
}

/// The operator's access to the statement spill region and both cancellation scopes.
#[derive(Clone)]
pub struct SpillAccess {
    region: Arc<SpillRegion>,
    cancellation: [CancellationToken; 2],
}

impl SpillAccess {
    pub fn new(region: Arc<SpillRegion>, cancellation: [CancellationToken; 2]) -> Self {
        Self { region, cancellation }
    }

    pub(crate) async fn create(&self, memory: &Arc<MemoryBudget>) -> Result<SpillWriter> {
        check_cancelled(&self.cancellation)?;
        self.region.create(memory).await
    }

    pub(crate) async fn reader(&self, file: &Arc<SpillFile>, memory: Arc<MemoryBudget>) -> Result<SpillReader> {
        file.reader(memory, self.cancellation.clone()).await
    }
}

/// The spill quota refusing more bytes: SQLSTATE 53400, which PostgreSQL reports when a query's temporary files
/// exceed `temp_file_limit`.
fn spill_limit(message: &str) -> rtdb_value::error::Anomaly {
    invalid(super::errors::SPILL_LIMIT, message)
}

pub struct SpillFile {
    runtime: Arc<dyn bijection_effects::Monotonic>,
    file: Option<ScratchFile>,
    run: Arc<()>,
    frame_ends: FundedVec<u64>,
    _manifest_charge: Arc<MemoryReservation>,
}

impl SpillFile {
    pub async fn reader(self: &Arc<Self>, memory: Arc<MemoryBudget>, cancellation: [CancellationToken; 2]) -> Result<SpillReader> {
        let file = Arc::clone(self);
        blocking(self.runtime.as_ref(), move || file.reader_blocking(memory, cancellation)).await.map(|reader| SpillReader(Some(reader)))
    }

    #[allow(clippy::expect_used, reason = "Only `Drop` takes the scratch file.")]
    fn scratch(&self) -> &ScratchFile { self.file.as_ref().expect("a live spill file owns its scratch") }

    fn reader_blocking(self: &Arc<Self>, memory: Arc<MemoryBudget>, cancellation: [CancellationToken; 2]) -> Result<BlockingReader> {
        check_cancelled(&cancellation)?;
        let file = self.scratch().open().map_err(io_error)?;
        Ok(BlockingReader { file, retained: Arc::clone(self), next_frame: Some(0), memory, cancellation })
    }
}

impl Drop for SpillFile {
    fn drop(&mut self) {
        if let Some(file) = self.file.take() {
            bijection_effects::release(self.runtime.as_ref(), file);
        }
    }
}

/// A frame boundary in the one run that issued it.
#[derive(Clone)]
pub struct SpillPosition {
    run: Arc<()>,
    frame: usize,
}

pub(crate) struct BlockingWriter {
    file: BufWriter<ScratchWriter>,
    run: Arc<()>,
    frame_ends: FundedVec<u64>,
    manifest_charge: Arc<MemoryReservation>,
    failure: Option<rtdb_value::error::Anomaly>,
    region: Arc<SpillRegion>,
}

impl BlockingWriter {
    pub fn position(&self) -> SpillPosition {
        SpillPosition { run: Arc::clone(&self.run), frame: self.frame_ends.len() }
    }

    pub fn plaintext_bytes(&self) -> u64 { self.frame_ends.last().copied().unwrap_or(0) }

    pub fn write_frame(&mut self, bytes: &[u8]) -> Result<()> {
        self.write_frame_parts(&[bytes])
    }

    fn write_frame_parts(&mut self, parts: &[&[u8]]) -> Result<()> {
        self.write_framed_parts(None, parts)
    }

    fn write_framed_parts(&mut self, marker: Option<u8>, parts: &[&[u8]]) -> Result<()> {
        let overflow = || invalid(super::errors::ROW_SIZE, "Spill row size overflow");
        let length = parts.iter().try_fold(0u64, |bytes, part| bytes.checked_add(part.len() as u64).ok_or_else(overflow))?;
        self.write_frame_with(marker, length, |file| {
            for part in parts { file.write_all(part).map_err(io_error)?; }
            Ok(())
        })
    }

    fn write_frame_with(
        &mut self, marker: Option<u8>, length: u64, write: impl FnOnce(&mut BufWriter<ScratchWriter>) -> Result<()>,
    ) -> Result<()> {
        if let Some(error) = &self.failure { return Err(error.clone()); }
        let start = self.plaintext_bytes();
        let Extent { start: frame_start, end } = spill_frames::extent(start, marker.is_some(), length)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Spill row size overflow"))?;
        let already_charged = self.file.get_ref().sealed_bytes_written();
        self.region
            .scratch
            .check_growth(start, end - start, already_charged)
            .map_err(|_| spill_limit("Query spill byte limit exceeded"))?;
        try_reserve(&mut self.frame_ends, spill_step::frame_slots_needed(marker.is_some()))?;

        let result = (|| {
            if let Some(marker) = marker {
                self.file.write_all(&1u64.to_le_bytes()).map_err(io_error)?;
                self.file.write_all(&[marker]).map_err(io_error)?;
            }
            self.file.write_all(&length.to_le_bytes()).map_err(io_error)?;
            write(&mut self.file)?;
            self.file.flush().map_err(io_error)?;
            if self.file.get_ref().plaintext_position() != end {
                return Err(replay_fault("Spill writer produced a different extent"));
            }
            Ok(())
        })();
        if let Err(error) = result {
            self.failure = Some(error.clone());
            return Err(error);
        }
        if marker.is_some() { self.frame_ends.push(frame_start); }
        self.frame_ends.push(end);
        Ok(())
    }

    pub fn write_single_join_record(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        if let Some(spans) = RecordSpans::exact(batch, IPC_ALIGNMENT, memory)? {
            return self.write_spanned_join_record(&spans);
        }
        self.write_encoded_join_record(batch, memory)
    }

    /// Writes a batch whose fixed schema the caller retains through spill and replay.
    pub(crate) fn write_encoded_join_record(&mut self, batch: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        let clear = rtdb_columnar::rows_only_within(batch, memory)?;
        let batch = clear.as_ref().map_or(batch, |(clear, _)| clear);
        let overflow = || invalid(super::errors::JOIN_SPILL, "Arrow spill encoding exceeds addressable memory");
        let bytes = batch.schema_ref().fields().iter().try_fold(8192usize, |bytes, field| {
            field.size().checked_mul(8).and_then(|size| bytes.checked_add(size)).ok_or_else(overflow)
        })?;
        let bound = spill_step::join_encode_scratch_bound(batch.get_array_memory_size(), bytes).ok_or_else(overflow)?;
        let _scratch = memory.reserve(bound)?;
        let (dictionaries, data) = IpcDataGenerator::default().encode(
            batch, &mut DictionaryTracker::new(false), &IpcWriteOptions::default(), &mut CompressionContext::default(),
        ).map_err(ipc_error)?;
        if !dictionaries.is_empty() { return Err(invalid(super::errors::JOIN_SPILL, "Spilled records require a dictionary-free schema")); }
        let header = (data.ipc_message.len() as u64).to_le_bytes();
        self.write_framed_parts(Some(3), &[&header, &data.ipc_message, &data.arrow_data])
    }

    pub(crate) fn write_spanned_join_record(&mut self, record: &RecordSpans) -> Result<()> {
        let (metadata, body) = record.metadata().map_err(ipc_error)?;
        let header = (metadata.len() as u64).to_le_bytes();
        let length = spill_step::spanned_join_frame_len(metadata.len(), body)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Spill row size overflow"))?;
        self.write_frame_with(Some(3), length, |file| {
            file.write_all(&header).map_err(io_error)?;
            file.write_all(&metadata).map_err(io_error)?;
            record.write_body(file).map_err(io_error)
        })
    }

    fn arrow_stream_length(
        schema: &EncodedData,
        dictionaries: &[EncodedData],
        record: &EncodedData,
        span_body: usize,
        end_marker_len: usize,
        error: &rtdb_value::error::Code,
    ) -> Result<u64> {
        const MESSAGE_PREFIX_BYTES: usize = 8;
        let overflow = || invalid(error.clone(), "Arrow spill frame size overflow");
        let length = [schema].into_iter().chain(dictionaries).chain([record])
            .try_fold(end_marker_len.checked_add(span_body).ok_or_else(overflow)?, |length, message| {
                let metadata = message.ipc_message.len().checked_add(MESSAGE_PREFIX_BYTES)
                    .and_then(|bytes| bytes.checked_next_multiple_of(IPC_ALIGNMENT)).ok_or_else(overflow)?;
                i32::try_from(metadata - MESSAGE_PREFIX_BYTES).map_err(|_| overflow())?;
                length.checked_add(metadata)
                    .and_then(|bytes| bytes.checked_add(message.arrow_data.len())).ok_or_else(overflow)
            })?;
        u64::try_from(length).map_err(|_| overflow())
    }

    fn encode_arrow_messages(
        batch: &RecordBatch,
        options: &IpcWriteOptions,
        spans: &Option<RecordSpans>,
        error: &rtdb_value::error::Code,
    ) -> Result<(EncodedData, Vec<EncodedData>, EncodedData, usize)> {
        let ipc_err = |cause| match cause {
            ArrowError::IoError(_, cause) => io_error(cause),
            cause => invalid(error.clone(), cause.to_string()),
        };
        let generator = IpcDataGenerator::default();
        let mut tracker = DictionaryTracker::new(false);
        let schema = generator.schema_to_bytes_with_dictionary_tracker(batch.schema_ref(), &mut tracker, options);
        let (dictionaries, record, span_body) = if let Some(spans) = spans {
            let (ipc_message, body) = spans.metadata().map_err(|cause| invalid(error.clone(), cause.to_string()))?;
            (Vec::new(), EncodedData { ipc_message, arrow_data: Vec::new() }, body)
        } else {
            let (dictionaries, record) = generator.encode(batch, &mut tracker, options, &mut CompressionContext::default())
                .map_err(ipc_err)?;
            (dictionaries, record, 0)
        };
        Ok((schema, dictionaries, record, span_body))
    }

    fn write_arrow(&mut self, marker: Option<u8>, batch: &RecordBatch, schema_bytes: usize, memory: &Arc<MemoryBudget>, error: rtdb_value::error::Code) -> Result<()> {
        const END_MARKER: [u8; 8] = [0xff, 0xff, 0xff, 0xff, 0, 0, 0, 0];
        let ipc_error = |cause| match cause {
            ArrowError::IoError(_, cause) => io_error(cause),
            cause => invalid(error.clone(), cause.to_string()),
        };
        let clear = rtdb_columnar::rows_only_within(batch, memory)?;
        let batch = clear.as_ref().map_or(batch, |(clear, _)| clear);
        let options = IpcWriteOptions::try_new(IPC_ALIGNMENT, false, MetadataVersion::V5).map_err(ipc_error)?;
        let spans = RecordSpans::exact(batch, IPC_ALIGNMENT, memory)?;
        let _scratch = if spans.is_none() {
            let bound = spill_step::arrow_spill_scratch_bound(batch.get_array_memory_size(), schema_bytes)
                .ok_or_else(|| invalid(error.clone(), "Arrow spill allocation bound overflow"))?;
            Some(memory.reserve(bound)?)
        } else { None };
        let (schema, dictionaries, record, span_body) = Self::encode_arrow_messages(batch, &options, &spans, &error)?;
        let length = Self::arrow_stream_length(&schema, &dictionaries, &record, span_body, END_MARKER.len(), &error)?;
        self.write_frame_with(marker, length, |file| {
            for message in [schema].into_iter().chain(dictionaries).chain([record]) {
                write_message(&mut *file, message, &options).map_err(ipc_error)?;
            }
            if let Some(spans) = &spans { spans.write_body(file).map_err(io_error)?; }
            file.write_all(&END_MARKER).map_err(io_error)
        })
    }

    /// Writes a whole page, as XTDB's spill writes whole Arrow batches: as one Arrow record where its columns have one,
    /// otherwise as its fragments. A budget or quota that cannot hold the page fails the query.
    pub fn write_columns(&mut self, batch: &ColumnBatch, schema: &rtdb_plan::Schema, memory: &Arc<MemoryBudget>) -> Result<()> {
        if batch.len == 0 { return self.write_frame(&[0]); }
        if with_borrowed_record(batch, schema, memory, |record| {
            let schema_bytes = rtdb_plan::schema_allocation_bound(schema)?;
            self.write_arrow(Some(1), record, schema_bytes, memory, super::errors::SPILL_COLUMNS)
        })? {
            return Ok(());
        }
        let mut fragments = FragmentBytes::new(memory);
        encode_batch(batch, memory, &mut fragments)?;
        let bytes = fragments.as_slice();
        self.write_frame_with(Some(2), bytes.len() as u64, |file| file.write_all(bytes).map_err(io_error))
    }

    pub fn finish(self) -> Result<Arc<SpillFile>> {
        if let Some(error) = self.failure { return Err(error); }
        let plaintext_bytes = self.frame_ends.last().copied().unwrap_or(0);
        let writer = self.file.into_inner().map_err(|error| io_error(error.into_error()))?;
        let file = writer.finish().map_err(io_error)?;
        if file.len() != plaintext_bytes {
            return Err(replay_fault("Spill manifest and file extent disagree"));
        }
        Ok(Arc::new(SpillFile { runtime: Arc::clone(&self.region.runtime), file: Some(file), run: self.run, frame_ends: self.frame_ends, _manifest_charge: self.manifest_charge }))
    }
}

type FragmentVector<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, &'a Arc<MemoryReservation>);

fn update_fragment_column_spans<'a>(
    source: &'a ColumnBatch,
    position: usize,
    first_layout: &mut Option<Option<(&'a Arc<ArrowField>, &'a Option<LogicalType>)>>,
    keep_spans: &mut bool,
    bytes: &mut usize,
) -> Result<bool> {
    let Some(vector) = spill_fragment_vector(source, position) else { return Ok(false); };
    let layout = vector.map(|(_, field, logical, _)| (field, logical));
    *keep_spans |= *first_layout.get_or_insert(layout) != layout
        || matches!(source.columns.get(position), Some(Column::Selected(_)));
    if let Some((array, _, logical, _)) = vector {
        *keep_spans |= nested_layout(array.data_type()) || array.data_type() == &DataType::Null;
        *bytes = bytes.checked_add(logical.as_ref().map_or(Ok(0), LogicalType::retained_bytes)?)
            .ok_or_else(size_error)?;
    }
    Ok(true)
}

fn fragment_span_budget(
    sources: &[ColumnBatch],
    position: usize,
    count: usize,
) -> Result<Option<usize>> {
    let mut first_layout = None;
    let mut keep_spans = false;
    let mut bytes = count.checked_mul(size_of::<Option<StoredVector>>())
        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    for source in sources.iter().filter(|source| source.len != 0) {
        if !update_fragment_column_spans(source, position, &mut first_layout, &mut keep_spans, &mut bytes)? {
            return Ok(None);
        }
    }
    Ok(keep_spans.then_some(bytes))
}

fn build_spanned_fragment_column(
    sources: &[ColumnBatch],
    position: usize,
    count: usize,
    rows: usize,
    bytes: usize,
    expansion: &mut Option<RowExpansion>,
    lease: &mut MemoryReservation,
    memory: &Arc<MemoryBudget>,
) -> Result<Column> {
    let expansion = if let Some(expansion) = expansion.as_ref() { expansion.clone() } else {
        let reservation = memory.reserve(PageSpans::bytes(count)?)?;
        let spans = PageSpans::new(count, sources.iter().filter(|s| s.len != 0).map(|s| s.len), reservation)?;
        expansion.insert(RowExpansion::PageSpans(Arc::new(spans))).clone()
    };
    lease.extend(bytes)?;
    let mut vectors_out = Vec::with_capacity(count);
    for source in sources.iter().filter(|s| s.len != 0) {
        let Some(vector) = spill_fragment_vector(source, position) else {
            return Err(super::broken("A spill fragment has no full vector"));
        };
        vectors_out.push(vector.map(|(array, field, logical, owner)| {
            (Arc::clone(array), Arc::clone(field), logical.clone(), Some(Arc::clone(owner)))
        }));
    }
    let cells = SelectedRows::Expanded { expansion, rows: 0..rows, input: None };
    Ok(Column::Selected(SelectedColumn { sources: Arc::new(vectors_out), cells }))
}

fn gather_fragment_column(
    sources: &[ColumnBatch],
    position: usize,
    rows: usize,
    lease: &mut MemoryReservation,
    memory: &Arc<MemoryBudget>,
) -> Result<Column> {
    let cells = sources.iter().enumerate().flat_map(|(index, source)| {
        (0..source.len).map(move |row| Some((index, row)))
    });
    #[allow(clippy::indexing_slicing, reason = "`cells` numbers the pages of `sources`.")]
    let source = |index: usize| &sources[index];
    let (column, _scratch) = gather_column_cells(source, cells, rows, position, false, memory)?;
    lease.extend(column.retained_bytes()?)?;
    Ok(column)
}

fn reassemble_multi_fragments(sources: &[ColumnBatch], width: usize, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let outside_source = || invalid(super::errors::COLUMN_GATHER, "Row position is outside its source batch");
    let rows = sources.iter().try_fold(0usize, |rows, source| {
        rows.checked_add(source.len).ok_or_else(|| invalid(super::errors::INVALID_SPILL, "Spilled page row count overflow"))
    })?;
    if rows == 0 { return Err(outside_source()); }
    let count = sources.iter().filter(|source| source.len != 0).count();
    let mut expansion: Option<RowExpansion> = None;
    let bytes = width.checked_mul(size_of::<Column>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(size_error)?;
    let mut reservation = memory.reserve(bytes)?;
    let lease = super::sole(&mut reservation)?;
    let mut columns = Vec::with_capacity(width);
    for position in 0..width {
        let column = match fragment_span_budget(sources, position, count)? {
            Some(bytes) => build_spanned_fragment_column(sources, position, count, rows, bytes, &mut expansion, lease, memory)?,
            None => gather_fragment_column(sources, position, rows, lease, memory)?,
        };
        columns.push(column);
    }
    ColumnBatch::settled(columns, rows, reservation)
}

fn reassemble_fragments(mut sources: Vec<ColumnBatch>, width: usize, memory: &Arc<MemoryBudget>) -> Result<ColumnBatch> {
    let outside_source = || invalid(super::errors::COLUMN_GATHER, "Row position is outside its source batch");
    let any_short = sources.iter().any(|source| source.columns.len() < width);
    match spill_step::reassemble_start_action(sources.len(), any_short) {
        ReassembleStart::EmptySources => Err(invalid(super::errors::INVALID_SPILL, "Spilled page has no Arrow fragments")),
        ReassembleStart::ShortWidth => Err(outside_source()),
        ReassembleStart::SingleSource => sources.pop().ok_or_else(outside_source),
        ReassembleStart::MultiSource => reassemble_multi_fragments(&sources, width, memory),
    }
}

fn selected_fragment_vector<'a>(
    selected: &'a SelectedColumn,
    len: usize,
    owner: &'a Arc<MemoryReservation>,
) -> Option<Option<FragmentVector<'a>>> {
    let (source, rows) = selected.cells.contiguous(0..len)?;
    if rows.start != 0 { return None; }
    match selected.sources.get(source)?.as_ref() {
        Some((array, field, logical, custody)) if array.len() == len => {
            Some(Some((array, field, logical, custody.as_ref().unwrap_or(owner))))
        }
        Some(_) => None,
        None => Some(None),
    }
}

fn spill_fragment_vector(batch: &ColumnBatch, position: usize) -> Option<Option<FragmentVector<'_>>> {
    let column = batch.columns.get(position)?;
    let owner = batch.column_reservation(position);
    match column {
        Column::Arrow { array, field, logical } if array.len() == batch.len => {
            let absent = spill_step::fragment_arrow_absent(
                array.data_type() == &DataType::Null,
                field.is_nullable(),
                logical.as_ref() == Some(&LogicalType::Nothing),
            );
            Some((!absent).then_some((array, field, logical, owner)))
        }
        Column::Selected(selected) if selected.cells.len() == batch.len => {
            selected_fragment_vector(selected, batch.len, owner)
        }
        _ => None,
    }
}

pub(crate) struct BlockingReader {
    // ScratchReader caches the current block across small reads and seeks.
    file: ScratchReader,
    retained: Arc<SpillFile>,
    next_frame: Option<usize>,
    memory: Arc<MemoryBudget>,
    cancellation: [CancellationToken; 2],
}

const REPLAY_CHUNK_BYTES: usize = 64 << 10;

fn cancelled() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(super::errors::QUERY_CANCELLED, "Query execution was cancelled")
}

fn check_cancelled(cancellation: &[CancellationToken; 2]) -> Result<()> {
    if cancellation.iter().any(CancellationToken::is_cancelled) { return Err(cancelled()); }
    Ok(())
}

fn read_frame_body(file: &mut impl Read, bytes: &mut [u8], cancellation: &[CancellationToken; 2]) -> Result<()> {
    for chunk in bytes.chunks_mut(REPLAY_CHUNK_BYTES) {
        check_cancelled(cancellation)?;
        file.read_exact(chunk).map_err(io_error)?;
    }
    Ok(())
}

impl BlockingReader {
    pub(crate) fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    pub fn seek(&mut self, position: &SpillPosition) -> Result<()> {
        if !Arc::ptr_eq(&position.run, &self.retained.run) {
            return Err(replay_fault("Spill position belongs to another run"));
        }
        self.seek_frame(position.frame)
    }

    pub fn rewind(&mut self) -> Result<()> { self.seek_frame(0) }

    fn seek_frame(&mut self, frame: usize) -> Result<()> {
        let offset = self.frame_start(frame)?;
        if self.next_frame.take().is_none() {
            return Err(replay_fault("Spill reader has a failed frame"));
        }
        self.file.seek(SeekFrom::Start(offset)).map_err(io_error)?;
        self.next_frame = Some(frame);
        Ok(())
    }

    fn frame_start(&self, frame: usize) -> Result<u64> {
        spill_frames::start_of(&self.retained.frame_ends, frame)
            .ok_or_else(|| replay_fault("Spill position exceeds the sealed frame count"))
    }

    fn begin_frame(&mut self) -> Result<Option<(usize, usize)>> {
        let frame = self.next_frame.take().ok_or_else(|| replay_fault("Spill reader has a failed frame"))?;
        let start = self.frame_start(frame)?;
        let Some(end) = self.retained.frame_ends.get(frame).copied() else {
            if start != self.retained.scratch().len() {
                return Err(replay_fault("Spill run ended before its sealed extent"));
            }
            self.file.check_extent().map_err(io_error)?;
            self.next_frame = Some(frame);
            return Ok(None);
        };
        let body = spill_frames::body(start, end, self.retained.scratch().len())
            .ok_or_else(|| replay_fault("Invalid sealed spill frame extent"))?;
        let mut prefix = [0u8; 8];
        self.file.read_exact(&mut prefix).map_err(io_error)?;
        if u64::from_le_bytes(prefix) != body {
            return Err(replay_fault("Spill frame length differs from its sealed extent"));
        }
        let length = usize::try_from(body).map_err(|_| replay_fault("Spill frame length exceeds addressable memory"))?;
        Ok(Some((frame + 1, length)))
    }

    pub fn read_frame(&mut self, expansion: usize) -> Result<Option<(Vec<u8>, Arc<MemoryReservation>)>> {
        check_cancelled(&self.cancellation)?;
        let Some((next, length)) = self.begin_frame()? else { return Ok(None); };
        let bound = spill_step::frame_read_reservation_bound(length, expansion)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Decoded spill size overflow"))?;
        let reservation = self.memory.reserve(bound)?;
        let mut bytes = vec![0; length];
        read_frame_body(&mut self.file, &mut bytes, &self.cancellation)?;
        self.next_frame = Some(next);
        Ok(Some((bytes, reservation)))
    }

    pub fn read_arrow(&mut self, allow_empty: bool, error: rtdb_value::error::Code) -> Result<Option<FundedBatch>> {
        let Some((bytes, mut reservation)) = self.read_frame(6)? else { return Ok(None); };
        let ipc_error = |cause: arrow_schema::ArrowError| invalid(error.clone(), cause.to_string());
        let mut bytes = Buffer::from_vec(bytes);
        let mut ipc = StreamDecoder::new();
        let batch = ipc.decode(&mut bytes).map_err(ipc_error)?
            .ok_or_else(|| invalid(super::errors::INVALID_SPILL, "Arrow spill frame contains no batch"))?;
        let has_more = ipc.decode(&mut bytes).map_err(ipc_error)?.is_some();
        if !spill_step::arrow_frame_admissible(allow_empty, batch.num_rows(), has_more, !bytes.is_empty()) {
            return Err(invalid(super::errors::INVALID_SPILL, "Arrow spill frame must contain exactly one admissible batch"));
        }
        ipc.finish().map_err(ipc_error)?;
        drop(ipc);
        let overflow = || invalid(error.clone(), "Arrow spill size overflow");
        let schema = batch.schema_ref().fields().iter().try_fold(256usize, |bytes, field| {
            field.size().checked_mul(4).and_then(|size| bytes.checked_add(size))
                .and_then(|bytes| bytes.checked_add(std::mem::size_of::<rtdb_columnar::Column>())).ok_or_else(overflow)
        })?;
        let data_bytes = batch.get_array_memory_size();
        let _total = data_bytes.checked_add(schema).ok_or_else(overflow)?;
        let schema_reservation = self.memory.reserve(schema)?;
        let lease = super::sole(&mut reservation)?;
        lease.settle_to(data_bytes)?;
        Ok(Some(FundedBatch::admit_transport(batch, reservation, None)?.with_schema_reservation(schema_reservation)))
    }

    pub(super) fn read_marker(&mut self) -> Result<Option<[u8; 1]>> {
        check_cancelled(&self.cancellation)?;
        let Some((next, length)) = self.begin_frame()? else { return Ok(None); };
        if !spill_step::marker_frame_length_valid(length) { return Err(replay_fault("Spill page marker must be one byte")); }
        let mut marker = [0];
        read_frame_body(&mut self.file, &mut marker, &self.cancellation)?;
        self.next_frame = Some(next);
        Ok(Some(marker))
    }

    pub fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        let Some(marker) = self.read_marker()? else { return Ok(None) };
        self.read_columns_frame(&marker, width)
    }

    pub fn read_columns_frame(&mut self, marker: &[u8], width: usize) -> Result<Option<ColumnBatch>> {
        let first = marker.first().copied().unwrap_or(u8::MAX);
        match spill_step::classify_page_marker(marker.len(), first) {
            SpillPageMarker::Empty => ColumnBatch::empty_with_width(width, &self.memory).map(Some),
            SpillPageMarker::ArrowRecord => {
                let batch = self.read_arrow(false, super::errors::SPILL_COLUMNS)?
                    .ok_or_else(|| invalid(super::errors::INVALID_SPILL, "Spilled Arrow page is absent"))?;
                ColumnBatch::from_funded(batch, &self.memory).map(Some)
            }
            SpillPageMarker::Fragments => {
                let (bytes, charge) = self.read_frame(1)?
                    .ok_or_else(|| invalid(super::errors::INVALID_SPILL, "Spilled Arrow fragments are absent"))?;
                let (bytes, _owner) = FundedAllocation::adopt_buffer(&Buffer::from_vec(bytes), charge, None);
                let batches = decode_batches(bytes, &self.memory)?;
                reassemble_fragments(batches, width, &self.memory).map(Some)
            }
            SpillPageMarker::Invalid => Err(invalid(super::errors::INVALID_SPILL, "Invalid spill page header")),
        }
    }

    fn parse_record_offset(bytes: &[u8]) -> Result<usize> {
        let type_error = || invalid(super::errors::JOIN_SPILL, "Malformed Arrow record frame");
        let prefix = bytes.get(..8).ok_or_else(type_error)?;
        let header_bytes: [u8; 8] = prefix.try_into().map_err(|_| type_error())?;
        let size = usize::try_from(u64::from_le_bytes(header_bytes)).map_err(|_| type_error())?;
        spill_step::record_header_offset(size, bytes.len()).ok_or_else(type_error)
    }

    fn validate_record_buffers(metadata: rtdb_arrow_ipc::RecordBatch<'_>, body_len: usize) -> Result<()> {
        let type_error = || invalid(super::errors::JOIN_SPILL, "Malformed Arrow record frame");
        let buffers = metadata.buffers().ok_or_else(type_error)?;
        for buffer in buffers {
            let start = usize::try_from(buffer.offset()).map_err(|_| type_error())?;
            let length = usize::try_from(buffer.length()).map_err(|_| type_error())?;
            if !rtdb_storage_encoding::slice_bound::within(start, length, body_len) { return Err(type_error()); }
        }
        Ok(())
    }

    pub fn read_record(&mut self, schema: &SchemaRef, retained_metadata: usize) -> Result<Option<FundedBatch>> {
        let Some((frame, reservation)) = self.read_frame(8)? else { return Ok(None); };
        let bytes = Buffer::from_vec(frame);
        let type_error = || invalid(super::errors::JOIN_SPILL, "Malformed Arrow record frame");
        let offset = Self::parse_record_offset(&bytes)?;
        let message = rtdb_arrow_ipc::root_as_message(bytes.get(8..offset).ok_or_else(type_error)?).map_err(ipc_error)?;
        let metadata = message.header_as_record_batch().ok_or_else(type_error)?;
        let body = bytes.slice(offset);
        if !spill_step::record_body_valid(message.bodyLength(), body.len(), metadata.compression().is_some()) {
            return Err(type_error());
        }
        Self::validate_record_buffers(metadata, body.len())?;
        let (body, body_owner) = rtdb_columnar::ipc::fund_ipc_body(&body, reservation, None);
        let funded = rtdb_columnar::ipc::decode_funded_record_batch(
            &body,
            body_owner.as_ref(),
            metadata,
            Arc::clone(schema),
            &Default::default(),
            None,
            &message.version(),
            &self.memory,
            None,
        )?;
        let extra = spill_step::record_retained_extra(funded.retained_bytes(), retained_metadata)
            .ok_or_else(|| invalid(super::errors::JOIN_SPILL, "Decoded spill size exceeds addressable memory"))?;
        let reservation = self.memory.reserve(extra)?;
        Ok(Some(funded.with_schema_reservation(reservation)))
    }
}

/// The buffer of each spill writer.
const WRITER_BUFFER_BYTES: usize = 8 << 10;

fn ipc_error(error: impl std::fmt::Display) -> rtdb_value::error::Anomaly { invalid(super::errors::JOIN_SPILL, error.to_string()) }

fn replay_fault(message: &'static str) -> rtdb_value::error::Anomaly {
    invalid(super::errors::SPILL_IO, message)
}

fn io_error(error: std::io::Error) -> rtdb_value::error::Anomaly {
    invalid(super::errors::SPILL_IO, error.to_string())
}

#[cfg(test)]
impl SpillFile {
    fn test_reader(self: &Arc<Self>, memory: &Arc<MemoryBudget>) -> Result<BlockingReader> {
        self.reader_blocking(Arc::clone(memory), [CancellationToken::new(), CancellationToken::new()])
    }
}

#[test]
fn cancelled_spill_body_stops_before_the_next_chunk() {
    struct CancelAfterRead<'a> {
        input: std::io::Cursor<&'a [u8]>,
        cancellation: &'a CancellationToken,
    }

    impl Read for CancelAfterRead<'_> {
        fn read(&mut self, bytes: &mut [u8]) -> std::io::Result<usize> {
            let read = self.input.read(bytes)?;
            self.cancellation.cancel();
            Ok(read)
        }
    }

    let cancellation = [CancellationToken::new(), CancellationToken::new()];
    let data = vec![7; REPLAY_CHUNK_BYTES + 1];
    let mut reader = CancelAfterRead { input: std::io::Cursor::new(&data[..]), cancellation: &cancellation[0] };
    let mut output = vec![0; data.len()];

    assert_eq!(read_frame_body(&mut reader, &mut output, &cancellation).unwrap_err(), cancelled());
    assert_eq!(reader.input.position(), REPLAY_CHUNK_BYTES as u64);
}

#[test]
fn a_configured_spill_limit_refuses_past_it() {
    let unlimited = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX).unwrap());
    assert!(unlimited.scratch.check_capacity(1 << 40).is_ok());
    let limited = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(1 << 10).unwrap()).unwrap());
    let mut writer = limited.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_frame(&vec![1u8; (1 << 10) - 8]).unwrap();
    assert!(writer.write_frame(&[0]).unwrap_err().is(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration))));
}

#[test]
fn empty_spill_page_needs_only_its_output_reservation() {
    let memory = MemoryBudget::new(256);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(9).unwrap()).unwrap());
    let batch = ColumnBatch::empty_with_width(0, &memory).unwrap();
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_columns(&batch, &rtdb_plan::Schema::default(), &memory).unwrap();
    drop(batch);

    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    let page = reader.read_columns(0).unwrap().unwrap();
    assert_eq!(page.len, 0);
    assert!(page.columns.is_empty());
    assert!(reader.read_columns(0).unwrap().is_none());
    drop(page);
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn malformed_column_spill_markers_fail_before_body_admission() {
    let memory = MemoryBudget::new(0);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(64).unwrap()).unwrap());
    let missing_marker = 1u64.to_le_bytes();
    let zero_width = 0u64.to_le_bytes();
    let wide_marker = u64::MAX.to_le_bytes();
    let unknown_marker = [1, 0, 0, 0, 0, 0, 0, 0, 3];
    for (bytes, expected) in [
        (&missing_marker[..1], replay_fault("Invalid sealed spill frame extent")),
        (&missing_marker[..], replay_fault("Spill frame length differs from its sealed extent")),
        (&zero_width[..], replay_fault("Spill page marker must be one byte")),
        (&wide_marker[..], replay_fault("Spill frame length differs from its sealed extent")),
        (&unknown_marker[..], invalid(super::errors::INVALID_SPILL, "Invalid spill page header")),
    ] {
        let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
        try_reserve(&mut writer.frame_ends, 1).unwrap();
        writer.frame_ends.push(bytes.len() as u64);
        writer.file.write_all(bytes).unwrap();
        let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
        let error = reader.read_columns(0).err().unwrap();
        assert_eq!(error, expected);
    }
}

#[test]
fn spill_bounds_the_body_by_its_frame_after_the_prefix() {
    let memory = MemoryBudget::new(1 << 20);
    let region = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX).unwrap());
    let mut writer = region.create_blocking(&memory).unwrap();
    writer.write_frame(&[0; 82]).unwrap();
    assert_eq!(writer.plaintext_bytes(), 90);
    try_reserve(&mut writer.frame_ends, 1).unwrap();
    writer.file.write_all(&16u64.to_le_bytes()).unwrap();
    writer.file.write_all(&[0; 2]).unwrap();
    writer.frame_ends.push(100);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0.len(), 82);
    let _stop_allocating = memory.reserve(memory.available_bytes()).unwrap();
    assert_eq!(reader.read_frame(1).err().unwrap(), replay_fault("Spill frame length differs from its sealed extent"));
    assert_eq!(reader.read_frame(1).err().unwrap(), replay_fault("Spill reader has a failed frame"));
}

#[test]
fn spill_positions_name_their_run_and_certified_end() {
    let memory = MemoryBudget::new(1 << 20);
    let region = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX).unwrap());
    let mut first = region.create_blocking(&memory).unwrap();
    let head = first.position();
    first.write_frame(b"first").unwrap();
    let end = first.position();
    let first = first.finish().unwrap();
    let mut second = region.create_blocking(&memory).unwrap();
    let wrong = second.position();
    second.write_frame(b"other").unwrap();
    let second = second.finish().unwrap();

    let mut reader = first.test_reader(&memory).unwrap();
    assert_eq!(reader.seek(&wrong).unwrap_err(), replay_fault("Spill position belongs to another run"));
    reader.seek(&end).unwrap();
    assert!(reader.read_frame(1).unwrap().is_none());
    reader.seek(&head).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, b"first");
    let physical = std::fs::File::options().write(true).open(first.scratch().path()).unwrap();
    physical.set_len(first.scratch().sealed_bytes() + 1).unwrap();
    assert_eq!(reader.read_frame(1).err().unwrap().code, super::errors::SPILL_IO);
    drop((reader, first, second));
    assert_eq!(memory.used_bytes(), 0);
}

#[test]
fn a_join_marker_straddling_scratch_blocks_needs_no_frame_allocation() {
    let memory = MemoryBudget::new(0);
    let region = Arc::new(SpillRegion::new(
        rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), u64::MAX,
    ).unwrap());
    let mut writer = region.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_frame(&vec![0; rtdb_scratch::SCRATCH_BLOCK_BYTES - 12]).unwrap();
    let marker = writer.position();
    writer.write_frame(&[3]).unwrap();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    for _ in 0..2 {
        reader.seek(&marker).unwrap();
        assert_eq!(reader.read_marker().unwrap(), Some([3]));
        assert_eq!(reader.read_marker().unwrap(), None);
    }
    reader.seek(&marker).unwrap();
    reader.cancellation[1].cancel();
    assert_eq!(reader.read_marker().unwrap_err(), cancelled());
}

#[test]
fn compacted_join_spill_does_not_leave_a_marker_after_quota_refusal() {
    let memory = MemoryBudget::new(1 << 20);
    let region = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(9).unwrap()).unwrap());
    let batch = RecordBatch::try_from_iter([("id", Arc::new(arrow_array::Int64Array::from(vec![1])) as ArrayRef)]).unwrap();
    let spans = RecordSpans::concat(&[&batch, &batch], IPC_ALIGNMENT, &memory).unwrap().unwrap();
    for using_spans in [false, true] {
        let mut writer = region.create_blocking(&memory).unwrap();
        let refused = if using_spans {
            writer.write_spanned_join_record(&spans).unwrap_err()
        } else {
            writer.write_encoded_join_record(&batch, &memory).unwrap_err()
        };
        assert_eq!(refused.code, super::errors::SPILL_LIMIT);
        assert_eq!(writer.plaintext_bytes(), 0);
        let file = writer.finish().unwrap();
        assert!(file.test_reader(&memory).unwrap().read_frame(1).unwrap().is_none());
        assert_eq!(region.retained_bytes(), 0);
    }
}

#[test]
fn join_spill_replays_small_records_across_offsets() {
    use arrow_array::{Int64Array, StringArray};
    use arrow_schema::{DataType, Field, Schema};

    let memory = MemoryBudget::new(1 << 20);
    let scratch = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1536).unwrap());
    let schema = Arc::new(Schema::new(vec![
        Field::new("key", DataType::Int64, false),
        Field::new("value", DataType::Utf8, true),
    ]));
    let batch = |key, value| RecordBatch::try_new(Arc::clone(&schema), vec![
        Arc::new(Int64Array::from(vec![key])), Arc::new(StringArray::from(vec![value])),
    ]).unwrap();
    let first = batch(1, Some("first"));
    let second = batch(2, None);
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_single_join_record(&first, &scratch).unwrap();
    let offset = writer.position();
    writer.write_single_join_record(&second, &scratch).unwrap();
    assert_eq!(scratch.used_bytes(), 0);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    reader.seek(&offset).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(&schema, 0).unwrap().unwrap().as_record_batch(), &second);
    assert!(reader.read_record(&schema, 0).unwrap().is_none());
    reader.rewind().unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(&schema, 0).unwrap().unwrap().as_record_batch(), &first);
    drop(reader);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.retained_bytes(), 0);
}

#[test]
fn single_join_spill_matches_the_encoded_record_with_only_span_scratch() {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array};

    let memory = MemoryBudget::new(1 << 24);
    let scratch = MemoryBudget::new(1 << 17);
    let rows = 1 << 15;
    let flags: BooleanArray = (0..=rows).map(|row| (row % 3 != 0).then_some(row % 2 == 0)).collect();
    let batch = RecordBatch::try_from_iter([
        ("key", Arc::new(Int64Array::from(vec![17; rows])) as ArrayRef),
        ("flag", Arc::new(flags.slice(1, rows)) as ArrayRef),
    ]).unwrap();
    let owned = FundedBatch::admit_raw(batch, &memory).unwrap();
    let batch = owned.as_record_batch();
    let (dictionaries, encoded) = IpcDataGenerator::default().encode(
        batch, &mut DictionaryTracker::new(false), &IpcWriteOptions::default(), &mut CompressionContext::default(),
    ).unwrap();
    assert!(dictionaries.is_empty());
    assert!(encoded.arrow_data.len() > scratch.limit_bytes());
    let mut expected = Vec::new();
    expected.extend_from_slice(&(encoded.ipc_message.len() as u64).to_le_bytes());
    expected.extend_from_slice(&encoded.ipc_message);
    expected.extend_from_slice(&encoded.arrow_data);
    let size = expected.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(size + 9).unwrap()).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_single_join_record(batch, &scratch).unwrap();
    assert_eq!(writer.plaintext_bytes(), size);
    let error = writer.write_single_join_record(batch, &scratch).unwrap_err();
    assert_eq!(error.code.name, "rtdb.query/spill-limit");
    assert!(error.is(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration))));
    assert_eq!(writer.plaintext_bytes(), size);
    assert_eq!(spill.retained_bytes(), ScratchRegion::sealed_size_for(size).unwrap());
    assert_eq!(scratch.used_bytes(), 0);

    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert!(reader.read_frame(1).unwrap().is_none());
    reader.rewind().unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [3]);
    assert_eq!(reader.read_record(batch.schema_ref(), 0).unwrap().unwrap().as_record_batch(), batch);
    drop((reader, owned));
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(spill.retained_bytes(), 0);
}

#[test]
fn homogeneous_spill_writes_exact_ipc_framing_and_checks_quota_before_writing() {
    use arrow_array::{Array, builder::StringDictionaryBuilder, types::Int32Type};
    use rtdb_arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};

    let memory = MemoryBudget::new(1 << 20);
    let mut dictionary = StringDictionaryBuilder::<Int32Type>::new();
    dictionary.append_value("left");
    dictionary.append_value("right");
    dictionary.append_value("left");
    let dictionary = dictionary.finish();
    let schema = Arc::new(Schema::new(vec![Field::new("key", dictionary.data_type().clone(), false)]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(dictionary)]).unwrap();
    let batch = FundedBatch::admit_raw(batch, &memory).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), batch.as_record_batch().schema_ref()).unwrap();
    reference.write(batch.as_record_batch()).unwrap();
    let expected = reference.into_inner().unwrap();
    let size = expected.len() as u64 + 8;

    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(size).unwrap()).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_arrow(None, batch.as_record_batch(), 0, &memory, super::errors::SPILL_COLUMNS).unwrap();
    assert_eq!(writer.write_arrow(None, batch.as_record_batch(), 0, &memory, super::errors::SPILL_COLUMNS).unwrap_err().code.name, "rtdb.query/spill-limit");
    assert_eq!(writer.plaintext_bytes(), size);
    assert_eq!(spill.retained_bytes(), ScratchRegion::sealed_size_for(size).unwrap());
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert!(reader.read_frame(1).unwrap().is_none());
    drop((reader, batch));
    assert_eq!(spill.retained_bytes(), 0);
    assert_eq!(memory.used_bytes(), 0);
}

/// Zero is a quota like any other, not a switch: it refuses the first byte written.
#[test]
fn a_zero_spill_quota_refuses_the_first_byte_as_an_exceeded_temporary_file_limit() {
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 0).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    let error = writer.write_frame(&[0]).unwrap_err();
    assert_eq!(error.code.name, "rtdb.query/spill-limit");
    assert!(error.is(&Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Configuration))));
    drop(writer);
    assert_eq!(spill.retained_bytes(), 0);
}

#[test]
fn column_spill_lends_funded_nested_payloads_to_the_writer() {
    use rtdb_columnar::Column;
    use rtdb_arrow_ipc::writer::StreamWriter;
    use rtdb_plan::{Binder, Schema};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

    let memory = MemoryBudget::new(2 << 20);
    let replay_memory = MemoryBudget::new(32 << 20);
    let ty = LogicalType::list(LogicalType::Scalar(ScalarType::Binary));
    let value = Value::list(vec![Value::Binary(vec![47; 1 << 20])]);
    let field = rtdb_columnar::to_field("input", &ty).unwrap()
        .with_metadata([("label", "payload")]);
    let array = rtdb_columnar::build_array(&ty, std::slice::from_ref(&value)).unwrap();
    let source = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![field.clone()])), vec![array]).unwrap();
    let batch = ColumnBatch::from_funded(FundedBatch::admit_raw(source.clone(), &memory).unwrap(), &memory).unwrap();
    let schema = Schema::new(vec![Binder::default().field("output", None, ty).unwrap()]).unwrap();
    let retained = memory.used_bytes();
    assert!(retained > 1 << 20);

    let expected_field = field.with_name("output");
    let expected = RecordBatch::try_new(Arc::new(arrow_schema::Schema::new(vec![expected_field.clone()])), source.columns().to_vec()).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), expected.schema_ref()).unwrap();
    reference.write(&expected).unwrap();
    let bytes = reference.into_inner().unwrap();
    let size = bytes.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(size + 9).unwrap()).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    assert_eq!(writer.write_columns(&batch, &schema, &memory).unwrap_err().code.name, "rtdb.query/spill-limit");
    assert_eq!(writer.plaintext_bytes(), size);
    assert_eq!(spill.peak_bytes(), ScratchRegion::sealed_size_for(size).unwrap());
    assert_eq!(memory.used_bytes(), retained);
    drop(batch);
    assert_eq!(memory.used_bytes(), 0);

    let file = writer.finish().unwrap();
    let mut reader = file.test_reader(&replay_memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [1]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, bytes);
    reader.rewind().unwrap();
    let page = reader.read_columns(1).unwrap().unwrap();
    let Column::Arrow { array, field, .. } = &page.columns[0] else { panic!("Expected a single Arrow record") };
    assert_eq!(field.as_ref(), &expected_field);
    assert_eq!(page.columns[0].value(0).unwrap(), value);
    assert!(reader.read_columns(1).unwrap().is_none());
    let array = Arc::clone(array);
    drop((page, reader, file));
    assert_eq!(spill.retained_bytes(), 0);
    assert!(replay_memory.used_bytes() > 1 << 20);
    drop(array);
    assert_eq!(replay_memory.used_bytes(), 0);
}

#[test]
fn homogeneous_spill_streams_exact_ipc_with_only_span_scratch() {
    use arrow_array::{ArrayRef, BooleanArray, Int64Array, ListArray, types::Int32Type};
    use rtdb_arrow_ipc::writer::StreamWriter;
    use arrow_schema::{Field, Schema};

    let memory = MemoryBudget::new(1 << 24);
    let scratch = MemoryBudget::new(1 << 18);
    let len = (1 << 15) + 1;
    let numeric = Arc::new(Int64Array::from(vec![17; len])) as ArrayRef;
    let flags: BooleanArray = (0..len + 1).map(|row| match row % 3 {
        0 => Some(false), 1 => Some(true), _ => None,
    }).collect();
    let flags = Arc::new(flags.slice(1, len)) as ArrayRef;
    let list = Arc::new(ListArray::from_iter_primitive::<Int32Type, _, _>(
        (0..len).map(|row| (row % 2 == 0).then_some([Some(2), None])),
    )) as ArrayRef;
    let schema = Arc::new(Schema::new_with_metadata(vec![
        Field::new("number", numeric.data_type().clone(), false).with_metadata([("unit", "rows")]),
        Field::new("flag", flags.data_type().clone(), true),
        Field::new("list", list.data_type().clone(), true),
    ], [("page", "spill")]));
    let batch = FundedBatch::admit_raw(RecordBatch::try_new(schema, vec![numeric, flags, list]).unwrap(), &memory).unwrap();
    let mut reference = StreamWriter::try_new(Vec::new(), batch.as_record_batch().schema_ref()).unwrap();
    reference.write(batch.as_record_batch()).unwrap();
    let expected = reference.into_inner().unwrap();
    let size = expected.len() as u64 + 17;

    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(size + 9).unwrap()).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_arrow(Some(1), batch.as_record_batch(), 0, &scratch, super::errors::SPILL_COLUMNS).unwrap();
    let error = writer.write_arrow(Some(1), batch.as_record_batch(), 0, &scratch, super::errors::SPILL_COLUMNS).unwrap_err();
    assert_eq!(error.code.name, "rtdb.query/spill-limit");
    assert_eq!(writer.plaintext_bytes(), size);
    assert_eq!(spill.retained_bytes(), ScratchRegion::sealed_size_for(size).unwrap());
    assert_eq!(spill.peak_bytes(), ScratchRegion::sealed_size_for(size).unwrap());
    assert_eq!(scratch.used_bytes(), 0);
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [1]);
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, expected);
    assert!(reader.read_frame(1).unwrap().is_none());
}

#[test]
fn homogeneous_spill_clears_unused_bits_in_aligned_bitmap_slices() {
    use arrow_array::{ArrayRef, BooleanArray, Int32Array};
    use rtdb_arrow_ipc::writer::StreamWriter;

    let memory = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1 << 16).unwrap());
    let arrays = [
        (Arc::new(BooleanArray::from(vec![true; 8]).slice(0, 3)) as ArrayRef, Arc::new(BooleanArray::from(vec![true; 3])) as ArrayRef),
        (Arc::new(Int32Array::from(vec![None, Some(1), None, Some(2), Some(3)]).slice(0, 3)) as ArrayRef,
            Arc::new(Int32Array::from(vec![None, Some(1), None])) as ArrayRef),
    ];
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    let expected = arrays.into_iter().map(|(array, rows)| {
        let rows = RecordBatch::try_from_iter_with_nullable([("value", rows, true)]).unwrap();
        let record = RecordBatch::try_new(rows.schema(), vec![array]).unwrap();
        assert!(RecordSpans::exact(&record, IPC_ALIGNMENT, &memory).unwrap().is_some());
        let batch = FundedBatch::admit_raw(record, &memory).unwrap();
        let mut reference = StreamWriter::try_new(Vec::new(), rows.schema_ref()).unwrap();
        reference.write(&rows).unwrap();
        writer.write_arrow(None, batch.as_record_batch(), 0, &memory, super::errors::SPILL_COLUMNS).unwrap();
        reference.into_inner().unwrap()
    }).collect::<Vec<_>>();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    for frame in expected { assert_eq!(reader.read_frame(1).unwrap().unwrap().0, frame); }
    assert!(reader.read_frame(1).unwrap().is_none());
}

#[test]
fn spill_replays_mixed_struct_fields_as_arrow_positions() {
    use rtdb_columnar::{Column, ColumnBatch, pack_evaluated_column};
    use rtdb_plan::{Binder, Schema};
    use rtdb_storage_encoding::{ordered::StructFields, value::Value};

    let memory = MemoryBudget::new(1 << 23);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1 << 20).unwrap());
    let values = [
        Value::Struct(StructFields::from([("a".into(), Value::I64(3))])),
        Value::Struct(StructFields::from([("b".into(), Value::Utf8("text".into()))])),
        Value::Struct(StructFields::from([("a".into(), Value::I64(5))])),
    ];
    let ty = values.iter().map(Value::logical_type).reduce(|left, right| left.join(&right)).unwrap();
    let schema = Schema::new(vec![Binder::default().field("doc", None, ty).unwrap()]).unwrap();
    let (column, charge) = pack_evaluated_column(&values, &memory).unwrap();
    let mut batch = ColumnBatch::settled(vec![], values.len(), memory.reserve(256).unwrap()).unwrap();
    batch.append_column(column, charge, &memory).unwrap();

    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    let file = writer.finish().unwrap();
    let wire_bytes = usize::try_from(spill.retained_bytes()).unwrap();
    let tight_memory = MemoryBudget::new(wire_bytes + (56 << 10));
    let mut tight_reader = file.test_reader(&tight_memory).unwrap();
    let detached = tight_reader.read_columns(1).unwrap().unwrap();
    for (row, expected) in values.iter().enumerate() {
        assert_eq!(&detached.columns[0].value(row).unwrap(), expected);
    }
    assert!(tight_reader.read_columns(1).unwrap().is_none());
    drop((tight_reader, detached));
    assert_eq!(tight_memory.used_bytes(), 0);

    let replay_memory = MemoryBudget::new(1 << 23);
    let mut reader = file.test_reader(&replay_memory).unwrap();
    let mut wide_reader = file.test_reader(&replay_memory).unwrap();
    assert_eq!(wide_reader.read_columns(2).err().unwrap().code.name, "rtdb.query/column-gather");
    drop(wide_reader);
    drop(file);
    let replayed = reader.read_columns(1).unwrap().unwrap();
    let Column::Selected(selected) = &replayed.columns[0] else { panic!("Expected mixed Arrow fields") };
    let retained = {
        let (source, _, _) = selected.source_layouts().next().unwrap();
        let source = source.as_any().downcast_ref::<arrow_array::StructArray>().unwrap();
        Arc::clone(source.column(0))
    };
    for (row, expected) in values.into_iter().enumerate() {
        assert_eq!(replayed.columns[0].value(row).unwrap(), expected);
    }
    assert!(reader.read_columns(1).unwrap().is_none());
    drop((reader, replayed));
    assert_eq!(spill.retained_bytes(), 0);
    assert!(replay_memory.used_bytes() > 0);
    drop(retained);
    assert_eq!(replay_memory.used_bytes(), 0);
}

#[test]
fn mixed_spill_replays_wide_decimal_parameters_inside_a_selected_record() {
    use rtdb_columnar::pack_evaluated_column;
    use rtdb_plan::{Binder, Schema};
    use rtdb_storage_encoding::{decimal_text::DecimalValue, ordered::StructFields, value::Value};

    let memory = MemoryBudget::new(8 << 20);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1 << 20).unwrap());
    let amount = Value::Decimal(DecimalValue::new(72i64.to_be_bytes().to_vec(), 300, 130, 64).unwrap());
    let values = [
        Value::Struct(StructFields::from([("amount".into(), amount)])),
        Value::Struct(StructFields::from([("label".into(), Value::Utf8("text".into()))])),
    ];
    let ty = values[0].logical_type().join(&values[1].logical_type());
    let schema = Schema::new(vec![Binder::default().field("doc", None, ty).unwrap()]).unwrap();
    let (column, charge) = pack_evaluated_column(&values, &memory).unwrap();
    let mut batch = ColumnBatch::settled(vec![], values.len(), memory.reserve(256).unwrap()).unwrap();
    batch.append_column(column, charge, &memory).unwrap();

    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_columns(&batch, &schema, &memory).unwrap();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    assert_eq!(reader.read_frame(1).unwrap().unwrap().0, [2]);
    reader.rewind().unwrap();
    let replayed = reader.read_columns(1).unwrap().unwrap();
    assert_eq!(replayed.len, values.len());
    for (row, expected) in values.iter().enumerate() {
        assert_eq!(&replayed.columns[0].value(row).unwrap(), expected);
    }
    assert!(reader.read_columns(1).unwrap().is_none());
}

#[test]
fn mixed_spill_assembly_keeps_whole_fragments_and_distinguishes_missing_cells() {
    use arrow_array::{ArrayRef, Int64Array, NullArray, StructArray};
    use arrow_schema::{DataType, Field, Schema};
    use rtdb_storage_encoding::{ordered::StructFields, value::Value};

    let backing = MemoryBudget::new(1 << 20);
    let memory = MemoryBudget::new(4096);
    let short = ColumnBatch::empty_with_width(0, &backing).unwrap();
    let error = reassemble_fragments(vec![short], 1, &memory).err().unwrap();
    assert_eq!(error.code.name, "rtdb.query/column-gather");
    let page = |array: ArrayRef| {
        let schema = Arc::new(Schema::new(vec![Field::new("x", array.data_type().clone(), true)]));
        let record = RecordBatch::try_new(schema, vec![array]).unwrap();
        ColumnBatch::from_funded(FundedBatch::admit_raw(record, &backing).unwrap(), &backing).unwrap()
    };
    let rows = 4096;
    let input = vec![7i64; rows];
    let nested = StructArray::from(vec![(
        Arc::new(Field::new("a", DataType::Int64, false)), Arc::new(Int64Array::from(input)) as ArrayRef,
    )]);
    let fragments = vec![
        page(Arc::new(nested)),
        ColumnBatch::empty_with_width(1, &backing).unwrap(),
        page(Arc::new(Int64Array::from(vec![None, Some(42)]))),
        page(Arc::new(NullArray::new(1))),
    ];
    let replay = reassemble_fragments(fragments, 1, &memory).unwrap();
    assert_eq!(replay.len, rows + 3);
    assert_eq!(replay.columns.len(), 1);
    let column = &replay.columns[0];
    let nested = Value::Struct(StructFields::from([("a".into(), Value::I64(7))]));
    assert_eq!(column.value(0).unwrap(), nested);
    assert_eq!(column.value(rows - 1).unwrap(), nested);
    assert!(matches!(column.arrow_cell(rows), Some(Some((array, _, _, row))) if array.is_null(row)));
    assert_eq!(column.value(rows + 1).unwrap(), Value::I64(42));
    assert!(matches!(column.arrow_cell(rows + 2), Some(None)));
    assert!(backing.used_bytes() > 0);
    drop(replay);
    assert_eq!(memory.used_bytes(), 0);
    assert_eq!(backing.used_bytes(), 0);
}

#[test]
fn malformed_spill_fragments_keep_the_decoder_error() {
    let memory = MemoryBudget::new(1 << 20);
    let spill = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), ScratchRegion::sealed_size_for(64).unwrap()).unwrap());
    let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
    writer.write_frame(&[2]).unwrap();
    writer.write_frame(&[0; 7]).unwrap();
    let mut reader = writer.finish().unwrap().test_reader(&memory).unwrap();
    let error = reader.read_columns(1).err().unwrap();
    assert_eq!(error.code.name, "rtdb.query/fragment-decode");
    assert!(error.message.as_deref().unwrap().contains("fragment frame is truncated"));
}

#[cfg(test)]
#[test]
fn sealed_spill_files_hold_no_readable_rows_and_replay_from_any_offset() {
    let memory = MemoryBudget::new(1 << 20);
    let secret = b"an erased row's payload, which must not reach the disk in the clear".to_vec();
    let long = vec![7; REPLAY_CHUNK_BYTES * 2 + 3];
    let mut ciphertexts = Vec::new();
    for region in [SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1 << 18).unwrap(), SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1 << 18).unwrap()] {
        let spill = Arc::new(region);
        let mut writer = spill.create_blocking(&MemoryBudget::new(1 << 20)).unwrap();
        writer.write_frame(b"first").unwrap();
        let start = writer.position();
        writer.write_frame(&secret).unwrap();
        writer.write_frame(&long).unwrap();
        let file = writer.finish().unwrap();
        let raw = std::fs::read(file.scratch().path()).unwrap();
        assert_eq!(raw.len() as u64, spill.retained_bytes(), "quota tracks sealed bytes including tags");
        assert!(!raw.windows(secret.len()).any(|window| window == secret.as_slice()), "spill is always sealed");
        ciphertexts.push(raw);
        let mut reader = file.test_reader(&memory).unwrap();
        reader.seek(&start).unwrap();
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, secret);
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, long);
        assert!(reader.read_frame(1).unwrap().is_none());
        reader.rewind().unwrap();
        assert_eq!(reader.read_frame(1).unwrap().unwrap().0, b"first".to_vec());
        drop((reader, file));
        assert_eq!(spill.retained_bytes(), 0);
    }
    assert_ne!(ciphertexts[0], ciphertexts[1], "each sealed region uses a fresh ephemeral key");
    assert_eq!(memory.used_bytes(), 0);
}

async fn blocking<T: Send + 'static>(runtime: &dyn bijection_effects::Monotonic, work: impl FnOnce() -> Result<T> + Send + 'static) -> Result<T> {
    rtdb_scratch::offload_blocking(runtime, work)
        .await
        .map_err(|error| invalid(super::errors::SPILL_IO, error.to_string()))?
}

// The blocking task owns the cursor until the operation completes. Cancelling its caller retires
// the cursor on the blocking thread, so a partially advanced reader cannot be used again.
async fn on_cursor<C: Send + 'static, T: Send + 'static>(
    runtime: Arc<dyn bijection_effects::Monotonic>, cursor: &mut Option<C>, work: impl FnOnce(&mut C) -> Result<T> + Send + 'static,
) -> Result<T> {
    let mut owned = cursor.take().ok_or_else(|| replay_fault("Spill cursor was retired"))?;
    let (owned, result) = blocking(runtime.as_ref(), move || {
        let result = work(&mut owned);
        Ok((owned, result))
    }).await?;
    *cursor = Some(owned);
    result
}

pub struct SpillWriter(Option<BlockingWriter>);

impl SpillWriter {
    pub fn position(&self) -> Result<SpillPosition> { self.writer().map(BlockingWriter::position) }
    pub fn plaintext_bytes(&self) -> Result<u64> { self.writer().map(BlockingWriter::plaintext_bytes) }

    fn writer(&self) -> Result<&BlockingWriter> {
        self.0.as_ref().ok_or_else(|| replay_fault("Spill writer was retired"))
    }

    pub(crate) async fn apply<T: Send + 'static>(
        &mut self, work: impl FnOnce(&mut BlockingWriter) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        on_cursor(Arc::clone(&self.writer()?.region.runtime), &mut self.0, work).await
    }

    pub async fn write_frame(&mut self, bytes: Vec<u8>) -> Result<()> {
        self.apply(move |writer| writer.write_frame(&bytes)).await
    }

    pub async fn write_columns(
        &mut self, batch: ColumnBatch, schema: Arc<rtdb_plan::Schema>, memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        let memory = Arc::clone(memory);
        self.apply(move |writer| writer.write_columns(&batch, &schema, &memory)).await
    }

    pub async fn finish(mut self) -> Result<Arc<SpillFile>> {
        let writer = self.0.take().ok_or_else(|| replay_fault("Spill writer was retired"))?;
        let runtime = Arc::clone(&writer.region.runtime);
        blocking(runtime.as_ref(), move || writer.finish()).await
    }
}

impl Drop for SpillWriter {
    fn drop(&mut self) {
        if let Some(BlockingWriter { file, region, .. }) = self.0.take() {
            // Release the manifest and discard unwritten bytes before retiring the scratch file.
            let (scratch, _) = file.into_parts();
            bijection_effects::release(region.runtime.as_ref(), scratch);
        }
    }
}

pub struct SpillReader(Option<BlockingReader>);

impl SpillReader {
    pub(crate) async fn apply<T: Send + 'static>(
        &mut self, work: impl FnOnce(&mut BlockingReader) -> Result<T> + Send + 'static,
    ) -> Result<T> {
        let reader = self.0.as_ref().ok_or_else(|| replay_fault("Spill reader was retired"))?;
        on_cursor(Arc::clone(&reader.retained.runtime), &mut self.0, work).await
    }

    pub async fn rewind(&mut self) -> Result<()> { self.apply(BlockingReader::rewind).await }

    pub async fn read_frame(&mut self, expansion: usize) -> Result<Option<(Vec<u8>, Arc<MemoryReservation>)>> {
        self.apply(move |reader| reader.read_frame(expansion)).await
    }

    pub async fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        self.apply(move |reader| reader.read_columns(width)).await
    }
}

impl Drop for SpillReader {
    fn drop(&mut self) {
        if let Some(BlockingReader { file, retained, .. }) = self.0.take() {
            bijection_effects::release(retained.runtime.as_ref(), file);
        }
    }
}

#[cfg(test)]
#[tokio::test]
async fn an_append_refusal_preserves_the_last_complete_spill_boundary() {
    let memory = MemoryBudget::new(1 << 20);
    let region = Arc::new(SpillRegion::new(rtdb_effects::system::entropy().as_ref(), &std::env::temp_dir(), rtdb_effects::system::monotonic(), 1024).unwrap());
    let mut writer = region.create(&memory).await.unwrap();
    writer.write_frame(vec![1]).await.unwrap();
    let boundary = writer.position().unwrap();
    let error = writer.write_frame(vec![0; 2048]).await.unwrap_err();
    assert_eq!(error.code, super::errors::SPILL_LIMIT);
    assert_eq!(writer.position().unwrap().frame, boundary.frame);
    assert_eq!(writer.plaintext_bytes().unwrap(), 9);
    writer.write_frame(vec![2]).await.unwrap();
    let file = writer.finish().await.unwrap();
    let mut reader = file.reader(memory, [CancellationToken::new(), CancellationToken::new()]).await.unwrap();
    assert_eq!(reader.read_frame(1).await.unwrap().unwrap().0, [1]);
    assert_eq!(reader.read_frame(1).await.unwrap().unwrap().0, [2]);
}

#[async_trait::async_trait]
impl super::sort::RunReader for SpillReader {
    async fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        SpillReader::read_columns(self, width).await
    }
}
