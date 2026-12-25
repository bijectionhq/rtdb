//! Parquet event file writer.
//!
//! [`ParquetEventWriter`] mirrors [`crate::ipc::ArrowFileWriter`] ergonomics while writing ZSTD-compressed
//! Parquet files with per-column encodings (`RLE_DICTIONARY` for `_iid`/`_op`, `DELTA_BINARY_PACKED`
//! for timestamps and integer governance columns, `DELTA_LENGTH_BYTE_ARRAY` for variable-length binary
//! governance columns) and full `rtdb.logical_schema` metadata.

use std::io::{BufWriter, Write};
#[cfg(test)]
use std::io::{Seek, SeekFrom};
use std::sync::Arc;

use arrow_array::RecordBatch;
use arrow_schema::Schema;
use parquet::{
    arrow::ArrowWriter,
    basic::{Compression, Encoding, ZstdLevel},
    file::{
        metadata::KeyValue,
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

use super::{
    PHYSICAL_OP_FIELD, ParquetWriteOptions, RTDB_LOGICAL_SCHEMA_META_KEY,
    allocation_add, allocation_mul, invalid,
    schema::EventParquetSchema,
};

/// Writes a sequence of validated `EventBatch` pages to a Parquet file in memory.
pub fn write_parquet_file(schema: &Schema, pages: &[RecordBatch], memory: &Arc<MemoryBudget>) -> Result<Vec<u8>> {
    write_parquet_pages(schema, pages, ParquetWriteOptions::default(), memory)
}

/// Writes an iterator of validated `EventBatch` pages to a Parquet file in memory with `options`.
/// `memory` pays for the schema, the footer and the copies that clear a page. The caller reserves the encoding.
/// Each non-empty page is flushed as one Row Group so `PageDirectory` leaf indices stay 1-to-1 with Row Groups.
pub fn write_parquet_pages<'a>(
    schema: &Schema,
    pages: impl IntoIterator<Item = &'a RecordBatch>,
    options: ParquetWriteOptions,
    memory: &Arc<MemoryBudget>,
) -> Result<Vec<u8>> {
    let mut writer = ParquetEventWriter::new_reserved_sink(Vec::new(), schema, options, memory)?;
    for page in pages {
        writer.write_page(page, memory)?;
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

/// Incremental Parquet event file writer matching [`crate::ipc::ArrowFileWriter`] ergonomics.
pub struct ParquetEventWriter<W: Write + Send> {
    writer: ArrowWriter<LimitedSink<W>>,
    plan: EventParquetSchema,
    options: ParquetWriteOptions,
    memory: Arc<MemoryBudget>,
    schema: Arc<MemoryReservation>,
    row_groups: Vec<Arc<MemoryReservation>>,
    row_group_meta_bound: usize,
}

#[cfg(test)]
impl<W: Write + Seek + Send> ParquetEventWriter<W> {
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
        let plan = EventParquetSchema::from_logical_schema(schema)?;
        let props = build_writer_properties(&plan, options)?;
        let capacity = buffer.as_ref().map_or(0, |buffer| buffer.bytes());
        let sink = LimitedSink {
            file: BufWriter::with_capacity(capacity, file),
            _buffer: buffer,
            position: 0,
            limit: byte_limit,
            sha256,
        };
        let writer = ArrowWriter::try_new(sink, Arc::clone(&plan.physical_schema), Some(props))
            .map_err(invalid)?;
        let row_group_meta_bound = allocation_mul(plan.physical_schema.fields().len().max(1), 512)?;
        Ok(Self {
            writer,
            plan,
            options,
            memory: Arc::clone(memory),
            schema: reservation,
            row_groups: Vec::new(),
            row_group_meta_bound,
        })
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

    /// Writes `batch` in streaming mode, flushing a new Row Group whenever buffered rows reach
    /// `options.max_row_group_rows`.
    pub fn write(&mut self, batch: &RecordBatch) -> Result<()> {
        if batch.num_rows() == 0 {
            return Ok(());
        }
        let (physical, _charges) = self.plan.encode_batch(batch, &self.memory)?;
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
        let _encoding = memory.reserve(encoding_bound(page)?)?;
        self.write_page(page, memory)
    }

    fn write_page(&mut self, page: &RecordBatch, memory: &Arc<MemoryBudget>) -> Result<()> {
        if page.num_rows() == 0 {
            return Ok(());
        }
        if self.writer.in_progress_rows() > 0 {
            self.flush_row_group()?;
        }
        let (physical, _charges) = self.plan.encode_batch(page, memory)?;
        self.writer.write(&physical).map_err(invalid)?;
        self.flush_row_group()
    }

    fn flush_row_group(&mut self) -> Result<()> {
        if self.writer.in_progress_rows() == 0 {
            return Ok(());
        }
        let charge = self.memory.reserve(self.row_group_meta_bound)?;
        self.writer.flush().map_err(invalid)?;
        self.row_groups.push(charge);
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
    #[cfg(test)]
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
        let _footer = self.memory.reserve(allocation_add(
            self.schema.bytes(),
            allocation_mul(self.row_groups.len(), self.row_group_meta_bound)?,
        )?)?;
        self.writer.into_inner().map_err(invalid)
    }
}

/// What encoding one page can take besides the page.
fn encoding_bound(page: &RecordBatch) -> Result<usize> {
    page.columns().iter().try_fold(
        allocation_add(schema_translation_bound(page.schema_ref())?, 4096)?,
        |bytes, column| allocation_add(bytes, allocation_mul(column.get_array_memory_size(), 4)?),
    )
}
