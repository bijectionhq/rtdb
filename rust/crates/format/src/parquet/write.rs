//! Parquet event file writer and padded Row-Group redaction helpers.
//!
//! [`ParquetEventWriter`] mirrors [`crate::ipc::ArrowFileWriter`] ergonomics while writing ZSTD-compressed
//! Parquet files with per-column encodings (`RLE_DICTIONARY` for `_iid`/`_op`, `DELTA_BINARY_PACKED`
//! for timestamps and integer governance columns, `DELTA_LENGTH_BYTE_ARRAY` for variable-length binary
//! governance columns) and full `rtdb.logical_schema` metadata.

use std::io::{BufWriter, Seek, SeekFrom, Write};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::{
            KeyValue, ParquetMetaData, ParquetMetaDataWriter, RowGroupMetaData,
        },
        properties::{EnabledStatistics, WriterProperties},
    },
    schema::types::ColumnPath,
};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::ipc::schema_translation_bound;
use rtdb_value::error::Result;
use sha2::{Digest, Sha256};

use crate::event::{
    COMMIT_POSITION_FIELD, DELETE_UNITS_FIELD, ENTITY_KEY_FIELD, EVENT_ORIGIN_FIELD,
    EVENT_POSITION_FIELD, RETRY_HORIZON_FIELD, WRITE_ADMISSION_FIELD,
};

use super::tail::{TAIL_BYTES, footer_place};
use super::{
    PARQUET_MAGIC, PHYSICAL_OP_FIELD, ParquetWriteOptions, RTDB_LOGICAL_SCHEMA_META_KEY,
    allocation_add, allocation_mul, invalid,
    pages::row_group_column_spans,
    schema::EventParquetSchema,
};

/// Writes a sequence of validated `EventBatch` pages to a Parquet file in memory.
pub fn write_parquet_file(schema: &Schema, pages: &[RecordBatch]) -> Result<Vec<u8>> {
    write_parquet_pages(schema, pages, ParquetWriteOptions::default())
}

/// Writes an iterator of validated `EventBatch` pages to a Parquet file in memory with `options`.
/// Each non-empty page is flushed as one Row Group so `PageDirectory` leaf indices stay 1-to-1 with Row Groups.
pub fn write_parquet_pages<'a>(
    schema: &Schema,
    pages: impl IntoIterator<Item = &'a RecordBatch>,
    options: ParquetWriteOptions,
) -> Result<Vec<u8>> {
    let mut writer = ParquetEventWriter::new_sink_with_options(Vec::new(), schema, options, u64::MAX, None, None)?;
    for page in pages {
        writer.write_page_unfunded(page)?;
    }
    writer.finish()
}

/// Builds canonical Parquet [`WriterProperties`] for an RTDB event schema.
fn build_writer_properties(
    plan: &EventParquetSchema,
    options: ParquetWriteOptions,
) -> Result<WriterProperties> {
    if options.max_row_group_rows == 0 {
        return Err(invalid("Parquet max_row_group_rows must be positive"));
    }
    let builder = WriterProperties::builder()
        // Explicit flushes preserve the mapping between event pages and Row Groups.
        .set_max_row_group_row_count(None)
        .set_offset_index_disabled(true)
        .set_key_value_metadata(Some(vec![KeyValue::new(
            RTDB_LOGICAL_SCHEMA_META_KEY.to_owned(),
            Some(serde_json::to_string(plan.logical_schema.as_ref()).map_err(invalid)?),
        )]));

    let level = options.zstd_level;
    #[cfg(any(test, feature = "sim"))]
    let level = match super::simulation::encoding(level) {
        super::simulation::Encoding::Plain => {
            // Column properties take precedence over defaults, so skip all production overrides.
            return Ok(builder
                .set_compression(Compression::UNCOMPRESSED)
                .set_encoding(Encoding::PLAIN)
                .set_dictionary_enabled(false)
                .set_statistics_enabled(EnabledStatistics::None)
                .set_bloom_filter_enabled(false)
                .build());
        }
        super::simulation::Encoding::Zstd(level) => level,
    };

    let level = ZstdLevel::try_new(level).map_err(invalid)?;
    let mut builder = builder
        .set_compression(Compression::ZSTD(level))
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_dictionary_enabled(ColumnPath::from("_iid"), true)
        .set_column_dictionary_enabled(ColumnPath::from(PHYSICAL_OP_FIELD), true);

    let phys = &plan.physical_schema;
    for delta_col in [
        "_system_from",
        "_valid_from",
        "_valid_to",
        "_recency",
        COMMIT_POSITION_FIELD,
        RETRY_HORIZON_FIELD,
    ] {
        if phys.index_of(delta_col).is_ok() {
            builder = builder
                .set_column_dictionary_enabled(ColumnPath::from(delta_col), false)
                .set_column_encoding(ColumnPath::from(delta_col), Encoding::DELTA_BINARY_PACKED);
        }
    }

    for var_bin_col in [ENTITY_KEY_FIELD, WRITE_ADMISSION_FIELD, DELETE_UNITS_FIELD] {
        if phys.index_of(var_bin_col).is_ok() {
            builder = builder
                .set_column_dictionary_enabled(ColumnPath::from(var_bin_col), false)
                .set_column_encoding(
                    ColumnPath::from(var_bin_col),
                    Encoding::DELTA_LENGTH_BYTE_ARRAY,
                );
        }
    }

    for fixed_bin_col in [EVENT_ORIGIN_FIELD, EVENT_POSITION_FIELD] {
        if phys.index_of(fixed_bin_col).is_ok() {
            builder = builder
                .set_column_dictionary_enabled(ColumnPath::from(fixed_bin_col), false)
                .set_column_encoding(ColumnPath::from(fixed_bin_col), Encoding::PLAIN);
        }
    }

    Ok(builder.build())
}

struct LimitedSink<W: Write> {
    file: BufWriter<W>,
    _buffer: Option<Arc<MemoryReservation>>,
    position: u64,
    limit: u64,
    sha256: Option<Sha256>,
}

impl<W: Write> Write for LimitedSink<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        if self
            .position
            .checked_add(bytes.len() as u64)
            .is_none_or(|position| position > self.limit)
        {
            return Err(std::io::Error::other("Parquet output byte limit exceeded"));
        }
        let count = self.file.write(bytes)?;
        self.position += count as u64;
        if let Some(hash) = &mut self.sha256 {
            let written = bytes.get(..count)
                .ok_or_else(|| std::io::Error::other("Parquet output took more bytes than it was given"))?;
            hash.update(written);
        }
        Ok(count)
    }

    fn flush(&mut self) -> std::io::Result<()> {
        self.file.flush()
    }
}

enum WriterAllocation {
    CallerReserved,
    Owned {
        memory: Arc<MemoryBudget>,
        _schema: Arc<MemoryReservation>,
        row_groups: Vec<Arc<MemoryReservation>>,
        row_group_meta_bound: usize,
    },
}

/// Incremental Parquet event file writer matching [`crate::ipc::ArrowFileWriter`] ergonomics.
pub struct ParquetEventWriter<W: Write + Send> {
    writer: ArrowWriter<LimitedSink<W>>,
    plan: EventParquetSchema,
    options: ParquetWriteOptions,
    allocation: WriterAllocation,
}

impl<W: Write + Seek + Send> ParquetEventWriter<W> {
    /// Opens a Parquet event writer over an empty seekable file positioned at offset zero.
    pub fn new(file: W, schema: &Schema) -> Result<Self> {
        Self::new_with_options(file, schema, ParquetWriteOptions::default())
    }

    /// Opens a Parquet event writer with explicit [`ParquetWriteOptions`].
    pub fn new_with_options(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
    ) -> Result<Self> {
        Self::new_bounded_with_options(file, schema, options, u64::MAX)
    }

    /// Rejects writes before the Parquet file would exceed `byte_limit`, including its footer.
    pub fn new_bounded(file: W, schema: &Schema, byte_limit: u64) -> Result<Self> {
        Self::new_bounded_with_options(file, schema, ParquetWriteOptions::default(), byte_limit)
    }

    /// Rejects writes before the Parquet file would exceed `byte_limit`, using `options`.
    pub fn new_bounded_with_options(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        byte_limit: u64,
    ) -> Result<Self> {
        Self::new_sink_with_options(Self::check_empty(file)?, schema, options, byte_limit, None, None)
    }

    /// Reserves schema and footer metadata overhead for this writer's lifetime.
    pub fn new_reserved(file: W, schema: &Schema, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::new_bounded_reserved_with_options(
            file,
            schema,
            ParquetWriteOptions::default(),
            u64::MAX,
            memory,
        )
    }

    /// Applies both the output byte limit and shared schema/footer memory budget.
    pub fn new_bounded_reserved(
        file: W,
        schema: &Schema,
        byte_limit: u64,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::new_bounded_reserved_with_options(
            file,
            schema,
            ParquetWriteOptions::default(),
            byte_limit,
            memory,
        )
    }

    /// Applies `options`, `byte_limit`, and shared schema/footer memory budget.
    pub fn new_bounded_reserved_with_options(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        byte_limit: u64,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::new_funded_sink(
            Self::check_empty(file)?,
            schema,
            options,
            byte_limit,
            memory,
            None,
            None,
        )
    }

    /// Writes Parquet while hashing every byte written to the underlying sink.
    pub fn new_hashed_bounded_reserved(
        file: W,
        schema: &Schema,
        byte_limit: u64,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::new_hashed_bounded_reserved_with_options(
            file,
            schema,
            ParquetWriteOptions::default(),
            byte_limit,
            memory,
        )
    }

    /// Writes Parquet with `options` while hashing every byte written to the underlying sink.
    pub fn new_hashed_bounded_reserved_with_options(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        byte_limit: u64,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::new_funded_sink(
            Self::check_empty(file)?,
            schema,
            options,
            byte_limit,
            memory,
            Some(Sha256::new()),
            None,
        )
    }

    fn check_empty(mut file: W) -> Result<W> {
        if file.stream_position().map_err(invalid)? != 0
            || file.seek(SeekFrom::End(0)).map_err(invalid)? != 0
        {
            return Err(invalid("Parquet output file must be empty and positioned at zero"));
        }
        Ok(file)
    }
}

impl<W: Write + Send> ParquetEventWriter<W> {
    /// Opens a Parquet writer over an append-only sink under the writer's memory reservation.
    pub fn new_reserved_sink(
        sink: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        Self::new_funded_sink(sink, schema, options, u64::MAX, memory, None, None)
    }

    fn new_sink_with_options(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        limit: u64,
        sha256: Option<Sha256>,
        buffer: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let plan = EventParquetSchema::from_logical_schema(schema)?;
        let props = build_writer_properties(&plan, options)?;
        let capacity = buffer.as_ref().map_or(0, |buffer| buffer.bytes());
        let sink = LimitedSink {
            file: BufWriter::with_capacity(capacity, file),
            _buffer: buffer,
            position: 0,
            limit,
            sha256,
        };
        let writer = ArrowWriter::try_new(sink, Arc::clone(&plan.physical_schema), Some(props))
            .map_err(invalid)?;
        Ok(Self {
            writer,
            plan,
            options,
            allocation: WriterAllocation::CallerReserved,
        })
    }

    fn new_funded_sink(
        file: W,
        schema: &Schema,
        options: ParquetWriteOptions,
        byte_limit: u64,
        memory: &Arc<MemoryBudget>,
        sha256: Option<Sha256>,
        buffer: Option<Arc<MemoryReservation>>,
    ) -> Result<Self> {
        let schema_bound = allocation_add(schema_translation_bound(schema)?, 4096)?;
        let reservation = memory.reserve(schema_bound)?;
        let mut writer =
            Self::new_sink_with_options(file, schema, options, byte_limit, sha256, buffer)?;
        let leaf_count = writer.plan.physical_schema.fields().len().max(1);
        let row_group_meta_bound = allocation_mul(leaf_count, 512)?;
        writer.allocation = WriterAllocation::Owned {
            memory: Arc::clone(memory),
            _schema: reservation,
            row_groups: Vec::new(),
            row_group_meta_bound,
        };
        Ok(writer)
    }

    /// Logical event schema accepted by this writer.
    pub fn schema(&self) -> &arrow_schema::SchemaRef {
        &self.plan.logical_schema
    }

    /// Number of bytes written to the sink so far (excluding unflushed buffered rows and footer).
    pub fn bytes_written(&self) -> u64 {
        self.writer.inner().position
    }

    /// Number of Row Groups flushed so far.
    #[cfg(test)]
    pub fn row_groups_written(&self) -> usize {
        self.writer.flushed_row_groups().len()
    }

    /// Lowers or adjusts the output byte limit between writes; already-written bytes must still fit.
    pub fn set_byte_limit(&mut self, byte_limit: u64) -> Result<()> {
        let sink = self.writer.inner_mut();
        if sink.position > byte_limit {
            return Err(invalid("Parquet output already exceeds the requested byte limit"));
        }
        sink.limit = byte_limit;
        Ok(())
    }

    /// Writes `batch` in streaming mode, flushing a new Row Group whenever buffered rows reach
    /// `options.max_row_group_rows`.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let physical = self.plan.encode_batch(batch)?;
        let max_rows = self.options.max_row_group_rows;
        let mut offset = 0usize;
        while offset < physical.num_rows() {
            let buffered = self.writer.in_progress_rows();
            let take = (max_rows.saturating_sub(buffered))
                .max(1)
                .min(physical.num_rows() - offset);
            if take == physical.num_rows() {
                self.writer.write(&physical).map_err(invalid)?;
            } else {
                self.writer.write(&physical.slice(offset, take)).map_err(invalid)?;
            }
            offset += take;
            if self.writer.in_progress_rows() >= max_rows {
                self.flush_row_group()?;
            }
        }
        Ok(())
    }

    /// Writes one compact event page as a single Parquet Row Group, charging encoding scratch
    /// against `memory` for the duration of the write (matching [`crate::ipc::ArrowFileWriter::write_event_page`]).
    ///
    /// Guarantees a 1-to-1 correspondence between `write_event_page` calls and Parquet Row Group
    /// ordinals so `PageDirectory` leaf indices map directly to Row Groups.
    pub fn write_event_page(
        &mut self,
        page: &RecordBatch,
        memory: &Arc<MemoryBudget>,
    ) -> Result<()> {
        let bound = page.columns().iter().try_fold(
            allocation_add(schema_translation_bound(page.schema_ref())?, 4096)?,
            |bytes, column| allocation_add(bytes, allocation_mul(column.get_array_memory_size(), 4)?),
        )?;
        let _encoding = memory.reserve(bound)?;
        self.write_page_unfunded(page)
    }

    fn write_page_unfunded(&mut self, page: &RecordBatch) -> Result<()> {
        if page.num_rows() == 0 {
            return Ok(());
        }
        if self.writer.in_progress_rows() > 0 {
            self.flush_row_group()?;
        }
        let physical = self.plan.encode_batch(page)?;
        self.writer.write(&physical).map_err(invalid)?;
        self.flush_row_group()
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.writer.in_progress_rows() == 0 {
            return Ok(());
        }
        let rg_charge = match &self.allocation {
            WriterAllocation::CallerReserved => None,
            WriterAllocation::Owned {
                memory,
                row_group_meta_bound,
                ..
            } => Some(memory.reserve(*row_group_meta_bound)?),
        };
        self.writer.flush().map_err(invalid)?;
        if let (WriterAllocation::Owned { row_groups, .. }, Some(charge)) =
            (&mut self.allocation, rg_charge)
        {
            row_groups.push(charge);
        }
        Ok(())
    }

    /// Flushes any remaining buffered rows, writes the Parquet footer, and returns the sink.
    pub fn finish(self) -> Result<W> {
        self.finish_sink()?
            .file
            .into_inner()
            .map_err(invalid)
    }

    /// Flushes any remaining buffered rows, writes the Parquet footer, and returns `(byte_length, sha256)`.
    pub fn finish_hashed(self) -> Result<(u64, [u8; 32])> {
        let sink = self.finish_sink()?;
        let hash = sink
            .sha256
            .ok_or_else(|| invalid("Parquet writer was opened without hashing"))?;
        Ok((sink.position, hash.finalize().into()))
    }

    fn finish_sink(mut self) -> Result<LimitedSink<W>> {
        if self.writer.in_progress_rows() > 0 {
            self.flush_row_group()?;
        }
        let _footer = match &self.allocation {
            WriterAllocation::CallerReserved => None,
            WriterAllocation::Owned {
                memory,
                _schema,
                row_groups,
                row_group_meta_bound,
            } => Some(memory.reserve(allocation_add(
                _schema.bytes(),
                allocation_mul(row_groups.len(), *row_group_meta_bound)?,
            )?)?),
        };
        self.writer.into_inner().map_err(invalid)
    }
}

/// A single redacted Parquet Row Group zero-padded to an exact target byte length, together with
/// its shifted [`RowGroupMetaData`] ready to patch into the base file's Parquet footer.
#[derive(Clone, Debug)]
pub struct PaddedRowGroup {
    /// Raw Row Group bytes starting at `orig_row_group_offset`, zero-padded to exact `orig_len`.
    pub bytes: Vec<u8>,
    /// Unpadded encoded Row Group length (`<= bytes.len()`).
    pub encoded_len: usize,
    /// Updated Row Group metadata with column chunk offsets shifted to `orig_row_group_offset`
    /// and refreshed min/max statistics containing no redacted values.
    pub metadata: RowGroupMetaData,
}

/// Encodes `redacted_batch` as a single Parquet Row Group zero-padded to `orig_len` bytes,
/// positioned at `orig_row_group_offset` with Row Group ordinal `row_group_ordinal`.
///
/// Returns `Ok(Some(padded))` when the encoded redacted Row Group fits within `orig_len`, or
/// `Ok(None)` when `redacted_len > orig_len` (signaling the caller to fall back to a whole-file
/// erasure rewrite).
pub fn write_redacted_row_group_padded(
    schema: &Schema,
    redacted_batch: &RecordBatch,
    orig_row_group_offset: u64,
    orig_len: usize,
    row_group_ordinal: i16,
    options: ParquetWriteOptions,
) -> Result<Option<PaddedRowGroup>> {
    if orig_row_group_offset < 4 {
        return Err(invalid("Parquet row group offset cannot precede PAR1 header"));
    }
    if redacted_batch.num_rows() == 0 {
        return Err(invalid("Redacted Parquet row group cannot be empty"));
    }
    let plan = EventParquetSchema::from_logical_schema(schema)?;
    let props = build_writer_properties(&plan, options)?;
    let physical = plan.encode_batch(redacted_batch)?;

    let mut standalone = Vec::new();
    let metadata = {
        let mut writer =
            ArrowWriter::try_new(&mut standalone, Arc::clone(&plan.physical_schema), Some(props))
                .map_err(invalid)?;
        writer.write(&physical).map_err(invalid)?;
        writer.flush().map_err(invalid)?;
        writer.close().map_err(invalid)?
    };

    if metadata.num_row_groups() != 1 {
        return Err(invalid("Expected single Row Group from redacted batch encoding"));
    }
    let (_, tail) = standalone.split_last_chunk::<TAIL_BYTES>().ok_or_else(|| invalid("Standalone Parquet file has no footer"))?;
    let footer_start = footer_place(standalone.len() as u64, *tail).map_err(invalid)?.start;
    let spans = row_group_column_spans(&metadata, footer_start)?;
    let (rg_start, rg_end) = spans.first().map(|(start, end, _)| (*start, *end))
        .ok_or_else(|| invalid("Standalone Parquet file has no row group"))?;
    if rg_start != 4 {
        return Err(invalid("Standalone Parquet row group must start immediately after PAR1"));
    }
    let encoded_len = usize::try_from(rg_end - rg_start).map_err(invalid)?;
    if encoded_len > orig_len {
        return Ok(None);
    }

    let mut bytes = Vec::with_capacity(orig_len);
    bytes.extend_from_slice(standalone.get(rg_start as usize..rg_end as usize)
        .ok_or_else(|| invalid("Standalone Parquet row group passes its file"))?);
    bytes.resize(orig_len, 0);

    let delta = i64::try_from(orig_row_group_offset).map_err(invalid)? - 4;
    let orig_rg = metadata.row_group(0).clone();
    let shifted_columns = orig_rg
        .columns()
        .iter()
        .map(|col| {
            let new_data_offset = col
                .data_page_offset()
                .checked_add(delta)
                .ok_or_else(|| invalid("Shifted Parquet data page offset overflows"))?;
            let new_dict_offset = col
                .dictionary_page_offset()
                .map(|off| {
                    off.checked_add(delta)
                        .ok_or_else(|| invalid("Shifted Parquet dictionary page offset overflows"))
                })
                .transpose()?;
            col.clone()
                .into_builder()
                .set_data_page_offset(new_data_offset)
                .set_dictionary_page_offset(new_dict_offset)
                .set_offset_index_offset(None)
                .set_offset_index_length(None)
                .set_column_index_offset(None)
                .set_column_index_length(None)
                .set_bloom_filter_offset(None)
                .set_bloom_filter_length(None)
                .build()
                .map_err(invalid)
        })
        .collect::<Result<Vec<_>>>()?;

    let shifted_rg = orig_rg
        .into_builder()
        .set_column_metadata(shifted_columns)
        .set_file_offset(i64::try_from(orig_row_group_offset).map_err(invalid)?)
        .set_ordinal(row_group_ordinal)
        .build()
        .map_err(invalid)?;

    Ok(Some(PaddedRowGroup {
        bytes,
        encoded_len,
        metadata: shifted_rg,
    }))
}

/// Re-serializes `orig_metadata` with `patched_row_groups` substituted at their Row Group indices,
/// prepending zero-padding bytes before the Thrift `FileMetaData` so the resulting footer page has
/// exact length `orig_footer_len` and ends with `[4-byte metadata_len][PAR1]`.
///
/// Refuses a replacement with another number of rows, because the index addresses rows by their place.
/// Returns `Ok(None)` when the updated footer exceeds `orig_footer_len` (signaling whole-file rewrite).
pub fn write_patched_footer_padded(
    orig_metadata: &ParquetMetaData,
    patched_row_groups: &[(usize, RowGroupMetaData)],
    orig_footer_len: usize,
) -> Result<Option<Vec<u8>>> {
    let mut builder = orig_metadata.clone().into_builder();
    let mut row_groups = builder.take_row_groups();
    for (rg_idx, patched) in patched_row_groups {
        let slot = row_groups.get_mut(*rg_idx).ok_or_else(|| {
            invalid(format!("Patched row group index {rg_idx} exceeds file row group count"))
        })?;
        if patched.num_rows() != slot.num_rows() {
            return Err(invalid(format!(
                "Patched row group {rg_idx} holds {} rows in place of {}",
                patched.num_rows(),
                slot.num_rows()
            )));
        }
        *slot = patched.clone();
    }
    let updated = builder
        .set_row_groups(row_groups)
        .set_column_index(None)
        .set_offset_index(None)
        .build();

    let mut raw_footer = Vec::new();
    ParquetMetaDataWriter::new(&mut raw_footer, &updated)
        .finish()
        .map_err(invalid)?;

    if raw_footer.len() > orig_footer_len {
        return Ok(None);
    }
    if !raw_footer.ends_with(PARQUET_MAGIC) {
        return Err(invalid("Serialized Parquet footer missing trailing PAR1 magic"));
    }

    let pad_len = orig_footer_len - raw_footer.len();
    let mut padded = Vec::with_capacity(orig_footer_len);
    padded.resize(pad_len, 0);
    padded.extend_from_slice(&raw_footer);
    Ok(Some(padded))
}
