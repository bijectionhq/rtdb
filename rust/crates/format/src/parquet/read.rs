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
use rtdb_value::error::Result;

use super::{
    PARQUET_MAGIC, allocation_add, allocation_mul, invalid, pages::row_group_column_spans,
    read_error, schema::EventParquetSchema,
};

trait ReadSeekSend: Read + Seek + Send {}
impl<T: Read + Seek + Send> ReadSeekSend for T {}

#[derive(Clone)]
struct SeekChunkReader {
    inner: Arc<Mutex<Box<dyn ReadSeekSend>>>,
    length: u64,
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
}

impl Read for SeekSliceRead {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if buf.is_empty() || self.position >= self.length {
            return Ok(0);
        }
        let remaining = usize::try_from(self.length - self.position).unwrap_or(usize::MAX);
        let limit = buf.len().min(remaining);
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| std::io::Error::other("Parquet reader lock is poisoned"))?;
        guard.seek(SeekFrom::Start(self.position))?;
        let read = guard.read(&mut buf[..limit])?;
        self.position += read as u64;
        Ok(read)
    }
}

impl ChunkReader for SeekChunkReader {
    type T = SeekSliceRead;

    fn get_read(&self, start: u64) -> parquet::errors::Result<Self::T> {
        if start > self.length {
            return Err(ParquetError::EOF(format!(
                "Expected to read at offset {start}, while file has length {}",
                self.length
            )));
        }
        Ok(SeekSliceRead {
            inner: Arc::clone(&self.inner),
            position: start,
            length: self.length,
        })
    }

    fn get_bytes(&self, start: u64, length: usize) -> parquet::errors::Result<Bytes> {
        let end = start
            .checked_add(length as u64)
            .ok_or_else(|| ParquetError::EOF("Parquet byte range overflows".to_owned()))?;
        if end > self.length {
            return Err(ParquetError::EOF(format!(
                "Expected to read {length} bytes at offset {start}, while file has length {}",
                self.length
            )));
        }
        let mut guard = self
            .inner
            .lock()
            .map_err(|_| ParquetError::General("Parquet reader lock is poisoned".to_owned()))?;
        guard.seek(SeekFrom::Start(start))?;
        let mut bytes = vec![0u8; length];
        guard.read_exact(&mut bytes)?;
        Ok(Bytes::from(bytes))
    }
}

#[derive(Clone)]
enum ParquetSource {
    Bytes(Bytes),
    Seek(SeekChunkReader),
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
    file_length: u64,
    footer_start: u64,
    row_group_ranges: Vec<Range<u64>>,
    encoded_page_sizes: Vec<usize>,
    page_decoding_bounds: Vec<usize>,
}

impl ParquetFileLayout {
    /// Conservative memory reservation bound for opening a [`ParquetEventFile`] from this layout.
    pub fn opening_allocation_bound(&self) -> Result<usize> {
        let meta = self.metadata.memory_size();
        let schema_bytes = self.plan.logical_schema_json.len();
        allocation_add(allocation_mul(allocation_add(meta, schema_bytes)?, 2)?, 16_384)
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

    /// Byte length of the Parquet footer (`FileMetaData` + 4-byte length + `PAR1`, including any
    /// trailing bytes after the last Row Group).
    pub fn footer_page_range(&self) -> Range<u64> {
        let start = self
            .row_group_ranges
            .last()
            .map_or(4, |range| range.end);
        start..self.file_length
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
    let file_length = reader.seek(SeekFrom::End(0)).map_err(read_error)?;
    if file_length < 12 {
        return Err(invalid("Parquet file shorter than its header and footer magic"));
    }
    reader.seek(SeekFrom::Start(0)).map_err(read_error)?;
    let mut head = [0u8; 4];
    reader.read_exact(&mut head).map_err(read_error)?;
    if &head != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no leading PAR1 magic"));
    }

    reader.seek(SeekFrom::Start(file_length - 8)).map_err(read_error)?;
    let mut tail = [0u8; 8];
    reader.read_exact(&mut tail).map_err(read_error)?;
    if &tail[4..] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no trailing PAR1 magic"));
    }
    let footer_len = u64::from(u32::from_le_bytes(tail[..4].try_into().map_err(invalid)?));
    let footer_start = file_length
        .checked_sub(8 + footer_len)
        .ok_or_else(|| invalid("Parquet footer exceeds its file"))?;
    if footer_start < 4 {
        return Err(invalid("Parquet footer overlaps the leading PAR1 header"));
    }
    let footer_usize = usize::try_from(footer_len).map_err(invalid)?;
    let footer_charge = reserve(allocation_add(footer_usize, 4096)?)?;
    reader.seek(SeekFrom::Start(footer_start)).map_err(read_error)?;
    let mut footer_bytes = vec![0u8; footer_usize];
    reader.read_exact(&mut footer_bytes).map_err(read_error)?;

    let metadata = Arc::new(ParquetMetaDataReader::decode_metadata(&footer_bytes).map_err(invalid)?);
    let plan = EventParquetSchema::from_parquet_metadata(&metadata)?;
    let layout = build_layout(metadata, plan, file_length, footer_start)?;
    Ok((layout, footer_charge))
}

fn inspect_bytes(bytes: &Bytes) -> Result<ParquetFileLayout> {
    let file_length = bytes.len() as u64;
    if file_length < 12 {
        return Err(invalid("Parquet file shorter than its header and footer magic"));
    }
    if &bytes[..4] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no leading PAR1 magic"));
    }
    let tail = &bytes[bytes.len() - 8..];
    if &tail[4..] != PARQUET_MAGIC {
        return Err(invalid("Parquet file has no trailing PAR1 magic"));
    }
    let footer_len = u64::from(u32::from_le_bytes(tail[..4].try_into().map_err(invalid)?));
    let footer_start = file_length
        .checked_sub(8 + footer_len)
        .ok_or_else(|| invalid("Parquet footer exceeds its file"))?;
    if footer_start < 4 {
        return Err(invalid("Parquet footer overlaps the leading PAR1 header"));
    }
    let footer_bytes = &bytes[footer_start as usize..bytes.len() - 8];
    let metadata = Arc::new(ParquetMetaDataReader::decode_metadata(footer_bytes).map_err(invalid)?);
    let plan = EventParquetSchema::from_parquet_metadata(&metadata)?;
    build_layout(metadata, plan, file_length, footer_start)
}

fn build_layout(
    metadata: Arc<ParquetMetaData>,
    plan: EventParquetSchema,
    file_length: u64,
    footer_start: u64,
) -> Result<ParquetFileLayout> {
    let spans = row_group_column_spans(&metadata, footer_start)?;
    let mut row_group_ranges = Vec::with_capacity(spans.len());
    let mut encoded_page_sizes = Vec::with_capacity(spans.len());
    let mut page_decoding_bounds = Vec::with_capacity(spans.len());

    for (idx, (rg_start, rg_end, _)) in spans.iter().enumerate() {
        let page_end = match spans.get(idx + 1) {
            Some((next_start, _, _)) => *next_start,
            None => *rg_end,
        };
        row_group_ranges.push(*rg_start..page_end);
        let compressed = usize::try_from(page_end - *rg_start).map_err(invalid)?;
        encoded_page_sizes.push(compressed);
        let rg = metadata.row_group(idx);
        let bound = row_group_decode_bound(rg, &ProjectionMask::all())?;
        page_decoding_bounds.push(bound);
    }

    Ok(ParquetFileLayout {
        metadata,
        plan,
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
    let num_rows = usize::try_from(rg.num_rows()).map_err(invalid)?;
    let mut uncompressed = 0usize;
    let mut compressed = 0usize;
    for (leaf_idx, col) in rg.columns().iter().enumerate() {
        if !mask.leaf_included(leaf_idx) {
            continue;
        }
        let u = usize::try_from(col.uncompressed_size()).map_err(invalid)?;
        let c = usize::try_from(col.compressed_size()).map_err(invalid)?;
        uncompressed = allocation_add(uncompressed, u)?;
        compressed = allocation_add(compressed, c)?;
    }
    // Account for compressed input buffers, decoded Arrow arrays, dense union buffers, and
    // mixed-op filter / polymorphic union reconstruction scratch.
    let rows_overhead = allocation_mul(num_rows, 48)?;
    let decoded = allocation_mul(uncompressed, 3)?;
    allocation_add(allocation_add(allocation_add(decoded, compressed)?, rows_overhead)?, 65_536)
}

/// Read-only Parquet event file reader supporting Row-Group random access, column projection
/// pushdown (`ProjectionMask::leaves`), zero-copy dense `UnionArray` reconstruction on the all-put
/// fast path, and `MemoryBudget` / `FundedBatch` admission matching [`crate::ipc::ArrowFile`].
pub struct ParquetEventFile {
    source: ParquetSource,
    arrow_metadata: ArrowReaderMetadata,
    layout: ParquetFileLayout,
    projected_put_columns: Option<Vec<String>>,
    projected_schema: SchemaRef,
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
        let layout = inspect_bytes(&bytes)?;
        Self::from_source_and_layout(ParquetSource::Bytes(bytes), layout)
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
        });
        Self::from_source_and_layout(source, layout)
    }

    fn from_source_and_layout(source: ParquetSource, layout: ParquetFileLayout) -> Result<Self> {
        let arrow_metadata = ArrowReaderMetadata::try_new(
            Arc::clone(&layout.metadata),
            ArrowReaderOptions::default(),
        )
        .map_err(invalid)?;
        let projected_schema = Arc::clone(&layout.plan.logical_schema);
        Ok(Self {
            source,
            arrow_metadata,
            layout,
            projected_put_columns: None,
            projected_schema,
        })
    }

    /// Reconstructed logical `EventBatch` schema (reflecting any active [`Self::project_event_payload`]).
    pub fn schema(&self) -> SchemaRef {
        Arc::clone(&self.projected_schema)
    }

    /// Full unprojected logical `EventBatch` schema of this Parquet file.
    pub fn full_schema(&self) -> SchemaRef {
        Arc::clone(&self.layout.plan.logical_schema)
    }

    /// Selects event system columns, `_id` (if present), and the named direct children of `put`
    /// for subsequent [`Self::read_page`] calls, matching [`crate::ipc::ArrowFile::project_event_payload`].
    pub fn project_event_payload(&mut self, columns: &[String]) {
        if let Ok(schema) = self.layout.plan.projected_logical_schema(columns, true) {
            self.projected_put_columns = Some(columns.to_vec());
            self.projected_schema = schema;
        }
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
    pub fn encoded_page_size(&self, page: usize) -> Result<usize> {
        self.layout
            .encoded_page_sizes
            .get(page)
            .copied()
            .ok_or_else(|| invalid("Parquet page exceeds its file"))
    }

    /// Conservative allocation bound for decoding Row Group `page` (accounting for active projection).
    pub fn page_allocation_bound(&self, page: usize) -> Result<usize> {
        if page >= self.page_count() {
            return Err(invalid("Parquet page exceeds its file"));
        }
        match &self.projected_put_columns {
            Some(cols) => {
                let mask = self
                    .layout
                    .plan
                    .projection_mask(self.layout.metadata.file_metadata().schema_descr(), Some(cols), true);
                row_group_decode_bound(self.layout.metadata.row_group(page), &mask)
            }
            None => self
                .layout
                .page_decoding_bounds
                .get(page)
                .copied()
                .ok_or_else(|| invalid("Parquet page exceeds its file")),
        }
    }

    /// Exact byte range of Row Group `page` in the underlying file.
    pub fn page_range(&self, page: usize) -> Result<Range<u64>> {
        self.layout.page_range(page)
    }

    /// Reads Row Group `row_group_index` as a logical `EventBatch`-compatible [`RecordBatch`],
    /// applying any active [`Self::project_event_payload`] via Parquet leaf projection pushdown.
    pub fn read_page(&mut self, row_group_index: usize) -> Result<RecordBatch> {
        let projected = self.projected_put_columns.clone();
        self.read_row_group_inner(row_group_index, projected.as_deref(), true)
    }

    /// Reads Row Group `row_group_index` pushing `put_columns` down to [`ProjectionMask::leaves`]
    /// so only event system columns and the requested `_put.<col>` chunks are read and decoded
    /// (matching [`crate::ipc::ArrowFile::read_event_page`]).
    pub fn read_page_projected(
        &mut self,
        row_group_index: usize,
        put_columns: &[String],
    ) -> Result<RecordBatch> {
        self.read_row_group_inner(row_group_index, Some(put_columns), false)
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
        if row_group_index >= self.page_count() {
            return Err(invalid("Parquet page exceeds its file"));
        }
        let mask = self.layout.plan.projection_mask(
            self.layout.metadata.file_metadata().schema_descr(),
            put_columns,
            include_id,
        );
        let bound = row_group_decode_bound(self.layout.metadata.row_group(row_group_index), &mask)?;
        let reservation = memory.reserve(bound)?;
        let batch = self.read_row_group_inner(row_group_index, put_columns, include_id)?;
        Ok((batch, reservation))
    }

    /// Number of rows stored in Row Group `row_group_index`.
    pub fn page_rows(&self, row_group_index: usize) -> Result<usize> {
        if row_group_index >= self.page_count() {
            return Err(invalid("Parquet page exceeds its file"));
        }
        usize::try_from(self.layout.metadata.row_group(row_group_index).num_rows()).map_err(invalid)
    }

    fn read_row_group_inner(
        &self,
        row_group_index: usize,
        put_columns: Option<&[String]>,
        include_id: bool,
    ) -> Result<RecordBatch> {
        if row_group_index >= self.page_count() {
            return Err(invalid("Parquet page exceeds its file"));
        }
        let rg = self.layout.metadata.row_group(row_group_index);
        let num_rows = usize::try_from(rg.num_rows()).map_err(invalid)?;
        if num_rows == 0 {
            let schema = match put_columns {
                Some(cols) => self.layout.plan.projected_logical_schema(cols, include_id)?,
                None => Arc::clone(&self.layout.plan.logical_schema),
            };
            return Ok(RecordBatch::new_empty(schema));
        }

        let mask = self.layout.plan.projection_mask(
            self.layout.metadata.file_metadata().schema_descr(),
            put_columns,
            include_id,
        );
        let mut reader = ParquetRecordBatchReaderBuilder::new_with_metadata(
            self.source.clone(),
            self.arrow_metadata.clone(),
        )
        .with_row_groups(vec![row_group_index])
        .with_projection(mask)
        .with_batch_size(num_rows.max(1))
        .build()
        .map_err(invalid)?;

        let mut batches = Vec::new();
        for next in &mut reader {
            batches.push(next.map_err(invalid)?);
        }

        let physical_batch = match batches.len() {
            0 => {
                let schema = match put_columns {
                    Some(cols) => self.layout.plan.projected_logical_schema(cols, include_id)?,
                    None => Arc::clone(&self.layout.plan.logical_schema),
                };
                return Ok(RecordBatch::new_empty(schema));
            }
            1 => batches.pop().expect("checked len == 1"),
            _ => {
                let schema = batches[0].schema();
                arrow_select::concat::concat_batches(&schema, &batches).map_err(invalid)?
            }
        };

        self.layout.plan.decode_batch(&physical_batch, put_columns, include_id)
    }
}
