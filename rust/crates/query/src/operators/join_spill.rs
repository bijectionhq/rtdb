use super::BatchShape;
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{mem::size_of, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_ipc::RecordSpans;
use rtdb_plan::Schema;
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::error::Result};

use {
    super::{operator_work::JoinWork, invalid, join_key::hash_join_row, spill::{BlockingReader, BlockingWriter,SpillFile, SpillPosition, SpillReader, SpillWriter}},
    rtdb_columnar::{Column, ColumnBatch, relayout_output}, super::{keys::{KeyHash, KeyColumns}},
};
use super::hash_split::{Nesting, Split};
use super::join_storage::partition_count;

const FRAME_ROWS: usize = 1024;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod replay_stats;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod join_spill_step;
use join_spill_step as step;
pub use replay_stats::ReplayStats;

impl ReplayStats {
    pub fn record(&self, observation: &dyn super::trace::OperatorObservation) {
        use super::trace::OperatorCounter;
        observation.add_counter(OperatorCounter::JoinSpillBuildReplayFrames, self.build_frames);
        observation.add_counter(OperatorCounter::JoinSpillProbeReplayFrames, self.probe_frames);
        observation.set_max_counter(OperatorCounter::JoinSpillPeakBuildPartitionRows, self.peak_build_partition_rows);
    }
}

pub fn compatible_schema(schema: &Schema) -> bool {
    fn compatible(ty: &LogicalType) -> bool {
        match ty {
            LogicalType::Null | LogicalType::Scalar(
                ScalarType::Bool | ScalarType::I8 | ScalarType::I16 | ScalarType::I32 | ScalarType::I64
                | ScalarType::F32 | ScalarType::F64 | ScalarType::Utf8 | ScalarType::Binary
                | ScalarType::FixedSizeBinary(_) | ScalarType::Uuid
            ) => true,
            LogicalType::Maybe(ty) => compatible(ty),
            LogicalType::List { kind: rtdb_storage_encoding::logical::ListKind::List | rtdb_storage_encoding::logical::ListKind::FixedSizeList(_), element } => compatible(element),
            LogicalType::Struct(fields) => fields.values().all(compatible),
            _ => false,
        }
    }
    schema.fields().iter().all(|field| compatible(&field.data_type))
}

pub fn layout_error() -> rtdb_value::error::Anomaly {
    invalid(super::errors::JOIN_SPILL_LAYOUT, "Join spill input requires another Arrow layout")
}

/// The record of a batch, and what holds the memory of its copied columns and of itself.
type LaidOut = (RecordBatch, Vec<Arc<MemoryReservation>>, Arc<MemoryReservation>);

/// Whether a column stored as `field` of type `ty` is written as it is for `target` of type `logical`.
fn fits_layout(field: &arrow_schema::Field, ty: &LogicalType, target: &arrow_schema::Field, logical: &LogicalType) -> bool {
    step::same_layout(
        field.data_type() == target.data_type(), field.metadata() == target.metadata(),
        ty.clone().maybe() == logical.clone().maybe(),
    )
}

/// The array of a column in its spilled form. A copy that it takes is charged to `copied`.
fn spilled_array(
    column: &Column, logical: &LogicalType, target: &arrow_schema::Field, memory: &Arc<MemoryBudget>,
    copied: &mut Vec<Arc<MemoryReservation>>,
) -> Result<Option<ArrayRef>> {
    match column {
        Column::Arrow { array, field, logical: Some(ty) } if fits_layout(field, ty, target, logical) => Ok(Some(Arc::clone(array))),
        Column::Selected(selected) if selected.source_layouts().all(|(_, field, ty)| ty.is_some_and(|ty| fits_layout(field, ty, target, logical))) => {
            Ok(relayout_output(column, logical, target, memory)?.map(|(array, charge)| {
                copied.push(charge);
                array
            }))
        }
        _ => Ok(None),
    }
}

struct SpillSchema {
    physical: SchemaRef,
    logical: Arc<Schema>,
    batch_metadata: usize,
    _reservation: Arc<MemoryReservation>,
}

impl SpillSchema {
    fn new(schema: &Schema, context: &dyn JoinWork) -> Result<Self> {
        let logical_metadata = rtdb_plan::schema_allocation_bound(schema)?;
        let bytes = step::schema_bytes(logical_metadata).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(bytes)?;
        let fields = schema.fields().iter().map(|field| {
            rtdb_columnar::to_field(&field.name, &field.data_type)
        }).collect::<Result<Vec<_>>>()?;
        let batch_metadata = step::charge_bytes(schema.len(), size_of::<Column>(), logical_metadata).ok_or_else(size_error)?;
        Ok(Self {
            physical: Arc::new(ArrowSchema::new(fields)),
            logical: Arc::new(schema.clone()),
            batch_metadata,
            _reservation: reservation,
        })
    }

    /// The batch as one Arrow record, or `None` where some type or column of it has no fixed layout.
    fn record(&self, source: &ColumnBatch, context: &dyn JoinWork) -> Result<Option<LaidOut>> {
        if !compatible_schema(&self.logical) { return Ok(None); }
        if source.columns.len() != self.logical.len() { return Ok(None); }
        let metadata = step::record_bytes(source.columns.len()).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(metadata)?;
        let mut copied = Vec::new();
        let Some(arrays) = self.arrays(source, context.memory(), &mut copied)? else { return Ok(None); };
        let options = RecordBatchOptions::new().with_row_count(Some(source.len));
        let record = RecordBatch::try_new_with_options(Arc::clone(&self.physical), arrays, &options).map_err(|_| layout_error())?;
        Ok(Some((record, copied, reservation)))
    }

    /// An array for each column of `source`, or `None` where one cannot be written in its spilled form.
    fn arrays(
        &self, source: &ColumnBatch, memory: &Arc<MemoryBudget>, copied: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<Vec<ArrayRef>>> {
        let mut arrays = Vec::with_capacity(source.columns.len());
        for ((column, logical), target) in source.columns.iter().zip(self.logical.fields()).zip(self.physical.fields()) {
            let Some(array) = spilled_array(column, &logical.data_type, target, memory, copied)? else { return Ok(None); };
            if !step::nulls_fit(target.is_nullable(), array.logical_null_count()) { return Ok(None); }
            arrays.push(array);
        }
        Ok(Some(arrays))
    }

    /// Writes the rows of one part, as a record where they have a fixed layout.
    async fn write_part(&self, selected: ColumnBatch, writer: &mut SpillWriter, context: &dyn JoinWork) -> Result<()> {
        let memory = context.memory();
        let Some((record, copied, reservation)) = self.record(&selected, context)? else {
            return writer.write_columns(selected, Arc::clone(&self.logical), memory).await;
        };
        let memory = Arc::clone(memory);
        writer.apply(move |writer| {
            let _owned = (selected, copied, reservation);
            writer.write_single_join_record(&record, &memory)
        }).await
    }

    async fn read(&self, reader: &mut SpillReader, at: Option<SpillPosition>) -> Result<Option<ColumnBatch>> {
        let physical = Arc::clone(&self.physical);
        let width = self.logical.len();
        let batch_metadata = self.batch_metadata;
        reader.apply(move |reader| {
            if let Some(position) = at { reader.seek(&position)?; }
            Self::read_blocking(reader, &physical, batch_metadata, width)
        }).await
    }

    fn read_blocking(reader: &mut BlockingReader, physical: &SchemaRef, batch_metadata: usize, width: usize) -> Result<Option<ColumnBatch>> {
        let Some((marker, _charge)) = reader.read_frame(1)? else { return Ok(None); };
        if step::holds_record(&marker) {
            let record = reader.read_record(physical, batch_metadata)?
                .ok_or_else(|| invalid(super::errors::JOIN_SPILL, "Join spill ended before its frame"))?;
            return ColumnBatch::from_funded(record, reader.memory()).map(Some);
        }
        reader.read_columns_frame(&marker, width)
    }

}

struct SpillRecord {
    record: RecordBatch,
    _source: ColumnBatch,
    _copied: Vec<Arc<MemoryReservation>>,
    _reservation: Arc<MemoryReservation>,
}

pub struct BlockWriter {
    writer: SpillWriter,
    schema: SpillSchema,
    blocks: usize,
    block_rows: i64,
    threshold: i64,
    queued: Vec<SpillRecord>,
    queued_rows: usize,
    queued_bytes: usize,
    _inventory: Arc<MemoryReservation>,
}

impl BlockWriter {
    pub async fn new(schema: &Schema, context: &dyn JoinWork) -> Result<Self> {
        Ok(Self {
            writer: context.create_spill().await?,
            schema: SpillSchema::new(schema, context)?,
            blocks: 0,
            block_rows: 0,
            threshold: context.join_build_rows(),
            queued: Vec::new(),
            queued_rows: 0,
            queued_bytes: 0,
            _inventory: context.memory().reserve(FRAME_ROWS.checked_mul(size_of::<SpillRecord>()).ok_or_else(size_error)?)?,
        })
    }

    pub async fn append(&mut self, batch: ColumnBatch, context: &dyn JoinWork) -> Result<()> {
        if batch.len == 0 { return Ok(()); }
        self.count_rows(batch.len)?;
        let Some((record, copied, reservation)) = self.schema.record(&batch, context)? else {
            self.flush(context).await?;
            return self.writer.write_columns(batch, Arc::clone(&self.schema.logical), context.memory()).await;
        };
        self.queue(SpillRecord { record, _source: batch, _copied: copied, _reservation: reservation }, context).await
    }

    /// Counts `rows` into the open block, and closes the block where they take it over the threshold.
    fn count_rows(&mut self, rows: usize) -> Result<()> {
        let rows = i64::try_from(rows).map_err(|_| size_error())?;
        let (open, closes) = step::block_after(self.block_rows, rows, self.threshold).ok_or_else(size_error)?;
        self.blocks = step::blocks_with(self.blocks, closes).ok_or_else(size_error)?;
        self.block_rows = open;
        Ok(())
    }

    async fn queue(&mut self, record: SpillRecord, context: &dyn JoinWork) -> Result<()> {
        let rows = record.record.num_rows();
        let bytes = record.record.get_array_memory_size();
        let too_long = step::passes(self.queued_rows, rows, FRAME_ROWS);
        let too_large = step::passes(self.queued_bytes, bytes, context.memory().limit_bytes() / 16);
        if step::writes_first(self.queued.len(), too_long, too_large) { self.flush(context).await?; }
        self.queued_rows = self.queued_rows.checked_add(rows).ok_or_else(size_error)?;
        self.queued_bytes = self.queued_bytes.checked_add(bytes).ok_or_else(size_error)?;
        if self.queued.is_empty() { self.queued.reserve_exact(FRAME_ROWS); }
        self.queued.push(record);
        if step::frame_full(self.queued_rows, FRAME_ROWS) { self.flush(context).await?; }
        Ok(())
    }

    async fn flush(&mut self, context: &dyn JoinWork) -> Result<()> {
        context.check_cancelled()?;
        if self.queued.is_empty() { return Ok(()); }
        let queued = std::mem::take(&mut self.queued);
        let memory = Arc::clone(context.memory());
        let schema = Arc::clone(&self.schema.physical);
        let inventory = Arc::clone(&self._inventory);
        self.queued = self.writer.apply(move |writer| {
            let _inventory = inventory;
            match queued.as_slice() {
                [record] => writer.write_single_join_record(&record.record, &memory)?,
                many => {
                    let _references = memory.reserve(many.len().checked_mul(size_of::<&RecordBatch>()).ok_or_else(size_error)?)?;
                    let records = many.iter().map(|record| &record.record).collect::<Vec<_>>();
                    if let Some(spans) = RecordSpans::concat(&records, 64, &memory)? {
                        writer.write_spanned_join_record(&spans)?;
                    } else {
                        write_compacted_records(&schema, writer, &records, &memory)?;
                    }
                }
            }
            let mut queue = queued;
            queue.clear();
            Ok(queue)
        }).await?;
        self.queued_rows = 0;
        self.queued_bytes = 0;
        Ok(())
    }

    pub async fn finish(self, context: &dyn JoinWork) -> Result<SpilledBlocks> {
        self.finish_counted(context, None).await
    }

    pub async fn finish_counted(mut self, context: &dyn JoinWork, total: Option<&mut u64>) -> Result<SpilledBlocks> {
        self.flush(context).await?;
        let blocks = step::blocks_with(self.blocks, step::open_block(self.block_rows)).ok_or_else(size_error)?;
        Ok(SpilledBlocks { file: finish_file(self.writer, total).await?, blocks, schema: self.schema })
    }
}

async fn finish_file(writer: SpillWriter, total: Option<&mut u64>) -> Result<Arc<SpillFile>> {
    let bytes = writer.plaintext_bytes()?;
    let file = writer.finish().await?;
    if let Some(total) = total { *total = step::spilled_total(*total, bytes); }
    Ok(file)
}

fn write_compacted_records(
    schema: &SchemaRef, writer: &mut BlockingWriter, records: &[&RecordBatch], memory: &Arc<MemoryBudget>,
) -> Result<()> {
    let batch = rtdb_columnar::kernel::concat_from_batches(schema, records, memory)
        .map_err(|error| {
            if matches!(error.kind, rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::LimitExceeded(limit)) if limit != rtdb_value::error::LimitKind::Configuration) {
                layout_error()
            } else {
                error
            }
        })?;
    writer.write_encoded_join_record(batch.as_record_batch(), memory)
}

pub struct SpilledBlocks {
    file: Arc<SpillFile>,
    blocks: usize,
    schema: SpillSchema,
}

impl SpilledBlocks {
    pub async fn shuffle(
        self, minimum: usize, context: &dyn JoinWork,
        hash: impl Fn(&ColumnBatch, usize) -> Result<u32> + Send,
    ) -> Result<Partitions> {
        self.shuffle_with(minimum, context, None, move |batch, hashes| hash_rows(hashes, context, |row| hash(batch, row))).await
    }

    pub async fn shuffle_keys(
        self, minimum: usize, context: &dyn JoinWork, positions: &[usize], shape: BatchShape, hashing: KeyHash,
        total: Option<&mut u64>,
    ) -> Result<Partitions> {
        self.shuffle_with(minimum, context, total, |batch, hashes| {
            if !positions.is_empty()
                && let Some(keys) = KeyColumns::projection(batch, positions).bind_typed(context)?
            {
                return keys.hash_into(hashes, context, hashing);
            }
            hash_rows(hashes, context, |row| hash_join_row(batch, row, positions, shape, hashing, context))
        }).await
    }

    async fn shuffle_with(
        self, minimum: usize, context: &dyn JoinWork, total: Option<&mut u64>,
        hash: impl Fn(&ColumnBatch, &mut [u32]) -> Result<()> + Send,
    ) -> Result<Partitions> {
        let memory = context.memory();
        let count = partition_count(self.blocks, minimum)?;
        let split = Split::of(count, 0)
            .ok_or_else(|| invalid(super::errors::JOIN_PARTITIONS, "Join partitions must be a power of two"))?;
        let base = step::charge_bytes(count, size_of::<Vec<SpillPosition>>(), 512).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(base)?;
        let mut offsets = Vec::with_capacity(count);
        offsets.resize_with(count, Vec::new);
        let width = self.schema.logical.len();
        let _columns = memory.reserve(width.checked_mul(size_of::<usize>()).ok_or_else(size_error)?)?;
        let positions: Vec<_> = (0..width).collect();
        let mut input = context.spill_reader(&self.file).await?;
        let mut writer = context.create_spill().await?;
        while let Some(batch) = self.schema.read(&mut input, None).await? {
            let _picks = memory.reserve(deal_scratch(count, batch.len)?)?;
            let mut hashes = vec![0; batch.len];
            hash(&batch, &mut hashes)?;
            for (picks, offsets) in split.deal(0, &hashes).into_iter().zip(&mut offsets) {
                if picks.is_empty() { continue; }
                context.check_cancelled()?;
                let selected = gather_rows(&[&batch], &picks, &positions, GatherCustody::Compact, memory)?;
                let at = writer.position()?;
                self.schema.write_part(selected, &mut writer, context).await?;
                let lease = super::sole(&mut reservation)?;
                lease.extend(4 * size_of::<SpillPosition>())?;
                offsets.push(at);
            }
        }
        Ok(Partitions { reader: context.spill_reader(&finish_file(writer, total).await?).await?, offsets, split, schema: self.schema, _reservation: reservation })
    }
}

/// The scratch to deal `rows` rows to `count` parts.
fn deal_scratch(count: usize, rows: usize) -> Result<usize> {
    step::deal_bytes(count, size_of::<Vec<(usize, usize)>>(), rows, size_of::<u32>() + 4 * size_of::<(usize, usize)>())
        .ok_or_else(size_error)
}

fn hash_rows(hashes: &mut [u32], context: &dyn JoinWork, hash: impl Fn(usize) -> Result<u32>) -> Result<()> {
    for (row, slot) in hashes.iter_mut().enumerate() {
        context.check_cancelled_at(row)?;
        *slot = hash(row)?;
    }
    Ok(())
}

pub struct Partitions {
    reader: SpillReader,
    offsets: Vec<Vec<SpillPosition>>,
    split: Split,
    schema: SpillSchema,
    _reservation: Arc<MemoryReservation>,
}

impl Partitions {
    pub fn count(&self) -> usize { self.offsets.len() }

    /// Which parts of `probe` each of these build parts reads.
    pub(crate) fn nesting(&self, probe: &Self) -> Result<Nesting> {
        Nesting::of(self.split, probe.split)
            .ok_or_else(|| invalid(super::errors::JOIN_PARTITIONS, "Join inputs are split by different hash bits"))
    }

    pub fn frames(&self, partition: usize) -> Result<usize> {
        self.offsets.get(partition).map(Vec::len)
            .ok_or_else(|| invalid(super::errors::JOIN_SPILL, "Join spill partition is absent"))
    }

    pub async fn read(&mut self, partition: usize, frame: usize) -> Result<ColumnBatch> {
        let offset = self.offsets.get(partition).and_then(|frames| frames.get(frame))
            .ok_or_else(|| invalid(super::errors::JOIN_SPILL, "Join spill frame is absent"))?;
        self.schema.read(&mut self.reader, Some(offset.clone())).await?
            .ok_or_else(|| invalid(super::errors::JOIN_SPILL, "Join spill ended before its frame"))
    }
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(super::errors::JOIN_SIZE, "Join spill exceeds supported row or allocation bounds") }
