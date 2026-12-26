//! Parquet event file reader with Row-Group random access, projection pushdown, and funded admission.

use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_buffer::Buffer;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use parquet::{
    arrow::{
        ProjectionMask,
        arrow_reader::{ArrowReaderMetadata, ArrowReaderOptions, ParquetRecordBatchReaderBuilder},
    },
    errors::ParquetError,
    file::{
        metadata::{ParquetMetaData, ParquetMetaDataReader},
        reader::{ChunkReader, Length},
    },
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::FundedBatch;
use rtdb_value::error::{Anomaly, Result};

use super::read_step;
use super::tail::{TAIL_BYTES, footer_place};
use super::{
    PARQUET_MAGIC, allocation_add, damaged, invalid, pages::row_group_column_spans,
    schema::EventParquetSchema,
};

trait ReadSeekSend: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeekSend for T {}

/// The first read that failed while one row group was decoded. The Parquet crate passes on only its text.
#[derive(Clone, Default)]
struct FailedRead(Arc<Mutex<Option<std::io::Error>>>);

impl FailedRead {
    fn note<T>(&self, read: std::io::Result<T>) -> std::io::Result<T> {
        read.map_err(|error| {
            let kind = error.kind();
            if kind != std::io::ErrorKind::Interrupted && let Ok(mut first) = self.0.lock() { first.get_or_insert(error); }
            kind.into()
        })
    }
}

fn unread(error: std::io::Error) -> Anomaly { crate::errors::CORRUPT_PARQUET.unread(error) }

#[derive(Clone)]
struct SeekChunkReader {
    inner: Arc<Mutex<Box<dyn ReadSeekSend>>>,
    length: u64,
    failed: FailedRead,
}

impl Length for SeekChunkReader {
    fn len(&self) -> u64 {
        self.length
    }
}

struct SeekSliceRead {
    inner: Arc<Mutex<Box<dyn ReadSeekSend>>>,
    position: u64,
    length: u64,
    failed: FailedRead,
}

impl Read for SeekSliceRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if !read_step::slice_read_has_data(buf.len(), self.position, self.length) {
            return Ok(0);
        }
        let remaining = usize::try_from(self.length - self.position).unwrap_or(usize::MAX);
        let limit = read_step::slice_read_cap(buf.len(), remaining);
        let read = self.failed.note(read_shared(&self.inner, |reader| {
            reader.seek(SeekFrom::Start(self.position))?;
            reader.read(buf.split_at_mut(limit).0)
        }))?;
        self.position += read as u64;
        Ok(read)
    }
}

fn read_shared<T>(
    inner: &Mutex<Box<dyn ReadSeekSend>>,
    read: impl FnOnce(&mut dyn ReadSeekSend) -> std::io::Result<T>,
) -> std::io::Result<T> {
    let mut reader = inner.lock().map_err(|_| std::io::Error::other("Parquet reader lock is poisoned"))?;
    read(&mut **reader)
}

impl ChunkReader for SeekChunkReader {
    type T = SeekSliceRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if !read_step::seek_start_valid(start, self.length) {
            return Err(ParquetError::EOF(format!(
                "Expected to read at offset {start}, while file has length {}",
                self.length
            )));
        }
        Ok(SeekSliceRead {
            inner: Arc::clone(&self.inner),
            position: start,
            length: self.length,
            failed: self.failed.clone(),
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        if read_step::byte_range_end(start, length as u64, self.length).is_none() {
            return Err(ParquetError::EOF(format!(
                "Expected to read {length} bytes at offset {start}, while file has length {}",
                self.length
            )));
        }
        let mut bytes = vec![0u8; length];
        self.failed.note(read_shared(&self.inner, |reader| {
            reader.seek(SeekFrom::Start(start))?;
            reader.read_exact(&mut bytes)
        }))?;
        Ok(Bytes::from(bytes))
    }
}

#[derive(Clone)]
enum ParquetSource {
    Bytes(Bytes),
    Seek(SeekChunkReader),
}

impl ParquetSource {
    /// This source with `failed` for the reads of one row group.
    fn noting(&self, failed: &FailedRead) -> Self {
        match self {
            Self::Bytes(bytes) => Self::Bytes(bytes.clone()),
            Self::Seek(seek) => Self::Seek(SeekChunkReader { failed: failed.clone(), ..seek.clone() }),
        }
    }
}

enum ParquetSourceRead {
    Bytes(bytes::buf::Reader<Bytes>),
    Seek(SeekSliceRead),
}

impl Read for ParquetSourceRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self {
            Self::Bytes(reader) => reader.read(buf),
            Self::Seek(reader) => reader.read(buf),
        }
    }
}

impl Length for ParquetSource {
    fn len(&self) -> u64 {
        match self {
            Self::Bytes(bytes) => bytes.len() as u64,
            Self::Seek(seek) => seek.len(),
        }
    }
}

impl ChunkReader for ParquetSource {
    type T = ParquetSourceRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        match self {
            Self::Bytes(bytes) => bytes.get_read(start).map(ParquetSourceRead::Bytes),
            Self::Seek(seek) => seek.get_read(start).map(ParquetSourceRead::Seek),
        }
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        match self {
            Self::Bytes(bytes) => bytes.get_bytes(start, length),
            Self::Seek(seek) => seek.get_bytes(start, length),
        }
    }
}

/// Pre-validated Parquet footer metadata and Row Group byte ranges produced by inspecting a file
/// before opening [`ParquetEventFile`]. Mirrors [`crate::ipc::FileLayout`].
#[derive(Clone, Debug)]
pub struct ParquetFileLayout {
    metadata: Arc<ParquetMetaData>,
    plan: EventParquetSchema,
    schema_bytes: usize,
    file_length: u64,
    footer_start: u64,
    row_group_ranges: Vec<Range<u64>>,
    encoded_page_sizes: Vec<usize>,
    page_decoding_bounds: Vec<usize>,
}

impl ParquetFileLayout {
    /// Conservative memory reservation bound for opening a [`ParquetEventFile`] from this layout.
    pub fn opening_allocation_bound(&self) -> Result<usize> {
        read_step::opening_allocation_bound_bytes(self.metadata.memory_size(), self.schema_bytes)
            .ok_or_else(|| damaged("Parquet opening allocation bound overflows"))
    }

    /// Number of Row Groups (RTDB data pages) in the Parquet file.
    pub fn page_count(&self) -> usize {
        self.row_group_ranges.len()
    }

    /// Total file byte length.
    pub fn file_length(&self) -> u64 {
        self.file_length
    }

    /// Byte offset where the Parquet `FileMetaData` footer starts.
    pub fn footer_start(&self) -> u64 {
        self.footer_start
    }

    /// Exact byte range of Row Group `page` in the file.
    pub fn page_range(&self, page: usize) -> Result<Range<u64>> {
        self.row_group_ranges
            .get(page)
            .cloned()
            .ok_or_else(|| invalid("Parquet page exceeds its file"))
    }

    /// Parsed Parquet file metadata.
    pub fn parquet_metadata(&self) -> &Arc<ParquetMetaData> {
        &self.metadata
    }
}

fn inspect_reader<R: Read + Seek + ?Sized>(
    reader: &mut R,
    mut reserve: impl FnMut(usize) -> Result<Arc<MemoryReservation>>,
) -> Result<(ParquetFileLayout, Arc<MemoryReservation>)> {
    let file_length = reader.seek(SeekFrom::End(0)).map_err(unread)?;
    let tail_pos = read_step::tail_offset(file_length)
        .ok_or_else(|| damaged("Parquet file shorter than its header and footer magic"))?;
    reader.seek(SeekFrom::Start(0)).map_err(unread)?;
    let mut head = [0u8; 4];
    reader.read_exact(&mut head).map_err(unread)?;
    if &head != PARQUET_MAGIC {
        return Err(damaged("Parquet file has no leading PAR1 magic"));
    }

    reader.seek(SeekFrom::Start(tail_pos)).map_err(unread)?;
    let mut tail = [0u8; TAIL_BYTES];
    reader.read_exact(&mut tail).map_err(unread)?;
    let footer = footer_place(file_length, tail).map_err(damaged)?;
    let footer_usize = usize::try_from(footer.end - footer.start).map_err(damaged)?;
    let charge = read_step::footer_charge_bytes(footer_usize)
        .ok_or_else(|| damaged("Parquet footer charge overflows"))?;
    let footer_charge = reserve(charge)?;
    reader.seek(SeekFrom::Start(footer.start)).map_err(unread)?;
    let mut footer_bytes = vec![0u8; footer_usize];
    reader.read_exact(&mut footer_bytes).map_err(unread)?;

    let layout = decode_layout(&footer_bytes, file_length, footer.start)?;
    Ok((layout, footer_charge))
}

fn inspect_bytes<T>(
    bytes: &Bytes,
    reserve: impl FnOnce(usize) -> Result<T>,
) -> Result<(ParquetFileLayout, T)> {
    let file_length = bytes.len() as u64;
    if !read_step::file_meets_min_parquet_len(file_length) {
        return Err(damaged("Parquet file shorter than its header and footer magic"));
    }
    if !bytes.starts_with(PARQUET_MAGIC) {
        return Err(damaged("Parquet file has no leading PAR1 magic"));
    }
    let (_, tail) = bytes.split_last_chunk::<TAIL_BYTES>()
        .ok_or_else(|| damaged("Parquet file shorter than its header and footer magic"))?;
    let footer = footer_place(file_length, *tail).map_err(damaged)?;
    let footer_bytes = bytes.get(footer.start as usize..footer.end as usize)
        .ok_or_else(|| damaged("Parquet footer passes its file"))?;
    let charge_bytes = read_step::footer_charge_bytes(footer_bytes.len())
        .ok_or_else(|| damaged("Parquet footer charge overflows"))?;
    let charge = reserve(charge_bytes)?;
    let layout = decode_layout(footer_bytes, file_length, footer.start)?;
    Ok((layout, charge))
}

fn decode_layout(
    footer_bytes: &[u8],
    file_length: u64,
    footer_start: u64,
) -> Result<ParquetFileLayout> {
    let metadata = Arc::new(ParquetMetaDataReader::decode_metadata(footer_bytes).map_err(damaged)?);
    let (plan, schema_bytes) = EventParquetSchema::from_parquet_metadata(&metadata)?;
    let spans = row_group_column_spans(&metadata, footer_start).map_err(damaged)?;
    let mut row_group_ranges = Vec::with_capacity(spans.len());
    let mut encoded_page_sizes = Vec::with_capacity(spans.len());
    let mut page_decoding_bounds = Vec::with_capacity(spans.len());

    for (idx, (rg_start, rg_end, _)) in spans.iter().enumerate() {
        let next_start = spans.get(idx + 1).map(|(next, _, _)| *next);
        let page_end = read_step::page_end_offset(*rg_end, next_start);
        row_group_ranges.push(*rg_start..page_end);
        let compressed = usize::try_from(page_end - *rg_start).map_err(damaged)?;
        encoded_page_sizes.push(compressed);
        let rg = metadata.row_group(idx);
        let bound = row_group_decode_bound(rg, &ProjectionMask::all()).map_err(damaged)?;
        page_decoding_bounds.push(bound);
    }

    Ok(ParquetFileLayout {
        metadata,
        plan,
        schema_bytes,
        file_length,
        footer_start,
        row_group_ranges,
        encoded_page_sizes,
        page_decoding_bounds,
    })
}

fn row_group_decode_bound(
    rg: &parquet::file::metadata::RowGroupMetaData,
    mask: &ProjectionMask,
) -> Result<usize> {
    let num_rows = usize::try_from(rg.num_rows()).map_err(damaged)?;
    let mut uncompressed = 0usize;
    let mut compressed = 0usize;
    for (leaf_idx, col) in rg.columns().iter().enumerate() {
        if !mask.leaf_included(leaf_idx) {
            continue;
        }
        let u = usize::try_from(col.uncompressed_size()).map_err(damaged)?;
        let c = usize::try_from(col.compressed_size()).map_err(damaged)?;
        uncompressed = allocation_add(uncompressed, u)?;
        compressed = allocation_add(compressed, c)?;
    }
    // Account for compressed input buffers, decoded Arrow arrays, dense union buffers, and
    // mixed-op filter / polymorphic union reconstruction scratch.
    read_step::row_group_decode_bound_bytes(uncompressed, compressed, num_rows)
        .ok_or_else(|| damaged("Parquet row group decode bound overflows"))
}

#[derive(Clone)]
struct Projection {
    mask: ProjectionMask,
    schema: SchemaRef,
}

/// Read-only Parquet event file reader supporting Row-Group random access, column projection
/// pushdown (`ProjectionMask::leaves`), zero-copy dense `UnionArray` reconstruction on the all-put
/// fast path, and `MemoryBudget` / `FundedBatch` admission matching [`crate::ipc::ArrowFile`].
pub struct ParquetEventFile {
    source: ParquetSource,
    arrow_metadata: ArrowReaderMetadata,
    layout: ParquetFileLayout,
    projection: Projection,
}

impl ParquetEventFile {
    /// Opens a Parquet event file from an immutable byte slice without copying.
    pub fn open(bytes: Arc<[u8]>) -> Result<Self> {
        Self::from_bytes(Bytes::from_owner(bytes))
    }

    /// Opens a Parquet event file from an Arrow [`Buffer`] without copying.
    pub fn from_buffer(buffer: Buffer) -> Result<Self> {
        struct OwnedBuffer(Buffer);
        impl AsRef<[u8]> for OwnedBuffer {
            fn as_ref(&self) -> &[u8] {
                self.0.as_slice()
            }
        }
        Self::from_bytes(Bytes::from_owner(OwnedBuffer(buffer)))
    }

    /// Opens a Parquet event file from [`Bytes`] without copying.
    pub fn from_bytes(bytes: Bytes) -> Result<Self> {
        let (layout, ()) = inspect_bytes(&bytes, |_| Ok(()))?;
        Self::from_source_and_layout(ParquetSource::Bytes(bytes), layout)
    }

    /// Inspects the footer directly in the leased bytes and reserves the opened file's metadata.
    pub fn from_bytes_reserved(
        bytes: Bytes,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(Self, Arc<MemoryReservation>)> {
        let (layout, _inspection) = inspect_bytes(&bytes, |bound| memory.reserve(bound))?;
        let opening = memory.reserve(layout.opening_allocation_bound()?)?;
        let file = Self::from_source_and_layout(ParquetSource::Bytes(bytes), layout)?;
        Ok((file, opening))
    }

    /// Opens a Parquet event file over any seekable reader (including [`crate::ipc::SparseFile`]).
    pub fn from_reader(mut reader: impl Read + Seek + Send + 'static) -> Result<Self> {
        let noop_budget = MemoryBudget::new(usize::MAX);
        let (layout, _charge) = inspect_reader(&mut reader, |bytes| noop_budget.reserve(bytes))?;
        Self::from_inspected_reader(reader, layout)
    }

    /// Inspects a seekable Parquet reader while reserving footer memory through `reserve`.
    pub fn inspect_reader_reserved<R: Read + Seek + ?Sized>(
        reader: &mut R,
        reserve: impl FnMut(usize) -> Result<Arc<MemoryReservation>>,
    ) -> Result<(ParquetFileLayout, Arc<MemoryReservation>)> {
        inspect_reader(reader, reserve)
    }

    /// Opens a Parquet event file from an already-inspected [`ParquetFileLayout`].
    pub fn from_inspected_reader(
        reader: impl Read + Seek + Send + 'static,
        layout: ParquetFileLayout,
    ) -> Result<Self> {
        let length = layout.file_length;
        let source = ParquetSource::Seek(SeekChunkReader {
            inner: Arc::new(Mutex::new(Box::new(reader))),
            length,
            failed: FailedRead::default(),
        });
        Self::from_source_and_layout(source, layout)
    }

    fn from_source_and_layout(source: ParquetSource, layout: ParquetFileLayout) -> Result<Self> {
        let arrow_metadata = ArrowReaderMetadata::try_new(
            Arc::clone(&layout.metadata),
            ArrowReaderOptions::default(),
        )
        .map_err(damaged)?;
        let projection = Projection {
            mask: ProjectionMask::all(),
            schema: Arc::clone(&layout.plan.logical_schema),
        };
        Ok(Self {
            source,
            arrow_metadata,
            layout,
            projection,
        })
    }

    /// Reconstructed logical `EventBatch` schema (reflecting any active [`Self::project_event_payload`]).
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projection.schema)
    }

    /// Full unprojected logical `EventBatch` schema of this Parquet file.
    pub fn full_schema(&self) -> SchemaRef {
        Arc::clone(&self.layout.plan.logical_schema)
    }

    /// Selects event system columns, `_id` (if present), and the named direct children of `put`
    /// for subsequent [`Self::read_page`] calls, matching [`crate::ipc::ArrowFile::project_event_payload`].
    #[cfg(test)]
    pub fn project_event_payload(&mut self, columns: &[String]) {
        if let Ok(schema) = self.layout.plan.projected_logical_schema(columns, true) {
            self.projection = Projection {
                mask: self.projection_mask(Some(columns), true),
                schema,
            };
        }
    }

    fn projection_mask(&self, columns: Option<&[String]>, include_id: bool) -> ProjectionMask {
        self.layout.plan.projection_mask(
            self.layout.metadata.file_metadata().schema_descr(),
            columns,
            include_id,
        )
    }

    /// Number of Row Groups (RTDB data pages) in this file.
    pub fn page_count(&self) -> usize {
        self.layout.page_count()
    }

    /// Underlying parsed Parquet metadata.
    pub fn parquet_metadata(&self) -> &Arc<ParquetMetaData> {
        &self.layout.metadata
    }

    /// Pre-validated file layout (Row Group byte ranges and footer metadata).
    pub fn layout(&self) -> &ParquetFileLayout {
        &self.layout
    }

    /// Encoded (compressed) byte length of Row Group `page` (including any trailing page padding).
    #[cfg(test)]
    pub fn encoded_page_size(&self, page: usize) -> Result<usize> {
        self.layout
            .encoded_page_sizes
            .get(page)
            .copied()
            .ok_or_else(|| invalid("Parquet page exceeds its file"))
    }

    /// Conservative allocation bound for decoding Row Group `page` (accounting for active projection).
    pub fn page_allocation_bound(&self, page: usize) -> Result<usize> {
        self.decode_bound(page, &self.projection.mask)
    }

    fn decode_bound(&self, page: usize, mask: &ProjectionMask) -> Result<usize> {
        let full = self.layout.page_decoding_bounds.get(page)
            .ok_or_else(|| invalid("Parquet page exceeds its file"))?;
        if mask == &ProjectionMask::all() {
            return Ok(*full);
        }
        row_group_decode_bound(self.layout.metadata.row_group(page), mask)
    }

    /// Exact byte range of Row Group `page` in the underlying file.
    pub fn page_range(&self, page: usize) -> Result<Range<u64>> {
        self.layout.page_range(page)
    }

    /// Reads Row Group `row_group_index` as a logical `EventBatch`-compatible [`RecordBatch`],
    /// applying any active [`Self::project_event_payload`] via Parquet leaf projection pushdown.
    pub fn read_page(&mut self, row_group_index: usize) -> Result<RecordBatch> {
        self.read_row_group_inner(row_group_index, self.projection.clone())
    }

    /// Reads Row Group `row_group_index` pushing `put_columns` down to [`ProjectionMask::leaves`]
    /// so only event system columns and the requested `_put.<col>` chunks are read and decoded
    /// (matching [`crate::ipc::ArrowFile::read_event_page`]).
    pub fn read_page_projected(
        &mut self,
        row_group_index: usize,
        put_columns: &[String],
    ) -> Result<RecordBatch> {
        let projection = Projection {
            mask: self.projection_mask(Some(put_columns), false),
            schema: self.layout.plan.projected_logical_schema(put_columns, false)?,
        };
        self.read_row_group_inner(row_group_index, projection)
    }

    /// Reads Row Group `row_group_index` into a [`FundedBatch`] reserved from `memory`.
    pub fn read_page_funded(
        &mut self,
        row_group_index: usize,
        memory: &Arc<MemoryBudget>,
    ) -> Result<FundedBatch> {
        let bound = self.page_allocation_bound(row_group_index)?;
        let reservation = memory.reserve(bound)?;
        let batch = self.read_page(row_group_index)?;
        FundedBatch::admit_transport(batch, reservation, None)
    }

    /// Reads Row Group `row_group_index` with `put_columns` projection pushed down, reserving its
    /// decode allocation from `memory` (matching [`crate::ipc::ArrowFile::read_event_page_reserved`]).
    pub fn read_page_projected_reserved(
        &mut self,
        row_group_index: usize,
        put_columns: &[String],
        memory: &Arc<MemoryBudget>,
    ) -> Result<(RecordBatch, Arc<MemoryReservation>)> {
        self.read_row_group_reserved(row_group_index, Some(put_columns), false, memory)
    }

    /// Reads Row Group `row_group_index` with optional `put_columns` projection pushed down to
    /// [`ProjectionMask::leaves`], reserving its decode allocation from `memory`.
    pub fn read_row_group_reserved(
        &self,
        row_group_index: usize,
        put_columns: Option<&[String]>,
        include_id: bool,
        memory: &Arc<MemoryBudget>,
    ) -> Result<(RecordBatch, Arc<MemoryReservation>)> {
        let mask = self.projection_mask(put_columns, include_id);
        let reservation = memory.reserve(self.decode_bound(row_group_index, &mask)?)?;
        let schema = match put_columns {
            Some(cols) => self.layout.plan.projected_logical_schema(cols, include_id)?,
            None => self.full_schema(),
        };
        let batch = self.read_row_group_inner(row_group_index, Projection { mask, schema })?;
        Ok((batch, reservation))
    }

    /// Number of rows stored in Row Group `row_group_index`.
    pub fn page_rows(&self, row_group_index: usize) -> Result<usize> {
        if !read_step::page_index_in_bounds(row_group_index, self.page_count()) {
            return Err(invalid("Parquet page exceeds its file"));
        }
        usize::try_from(self.layout.metadata.row_group(row_group_index).num_rows()).map_err(damaged)
    }

    fn read_row_group_inner(
        &self,
        row_group_index: usize,
        Projection { mask, schema }: Projection,
    ) -> Result<RecordBatch> {
        let num_rows = self.page_rows(row_group_index)?;
        if !read_step::row_group_has_rows(num_rows) {
            return Ok(RecordBatch::new_empty(schema));
        }
        let failed = FailedRead::default();
        let reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.source.noting(&failed),
            self.arrow_metadata.clone(),
        )
        .with_row_groups(vec![row_group_index])
        .with_projection(mask)
        .with_batch_size(num_rows)
        .build()
        .map_err(|error| failed.undecoded(&error))?;

        match collect_physical_batch(reader, &failed)? {
            Some(physical_batch) => EventParquetSchema::decode_batch(&physical_batch, schema),
            None => Ok(RecordBatch::new_empty(schema)),
        }
    }
}

impl FailedRead {
    fn undecoded(&self, error: &dyn std::fmt::Display) -> Anomaly {
        match self.0.lock().map(|mut first| first.take()) {
            Ok(None) => damaged(error),
            Ok(Some(error)) => unread(error),
            Err(_) => unread(std::io::Error::other("Parquet reader lock is poisoned")),
        }
    }
}

fn collect_physical_batch<E: std::fmt::Display>(
    mut reader: impl Iterator<Item = std::result::Result<RecordBatch, E>>,
    failed: &FailedRead,
) -> Result<Option<RecordBatch>> {
    let Some(first) = reader.next().transpose().map_err(|error| failed.undecoded(&error))? else {
        return Ok(None);
    };
    let Some(second) = reader.next().transpose().map_err(|error| failed.undecoded(&error))? else {
        return Ok(Some(first));
    };
    let physical = first.schema();
    let mut batches = vec![first, second];
    for next in reader {
        batches.push(next.map_err(|error| failed.undecoded(&error))?);
    }
    arrow_select::concat::concat_batches(&physical, &batches).map_err(damaged).map(Some)
}
