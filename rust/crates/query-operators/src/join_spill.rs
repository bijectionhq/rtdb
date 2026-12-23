use crate::BatchShape;
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{mem::size_of, sync::Arc};

use arrow_array::{Array, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_format::ipc::RecordSpans;
use rtdb_plan::Schema;
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result};

use {
    crate::{batch_join::JoinWork, invalid, join_key::hash_join_row, spill::{BlockingReader, BlockingWriter,SpillFile, SpillPosition, SpillReader, SpillWriter}},
    rtdb_columnar::{Column, ColumnBatch, relayout_output}, crate::{keys::{KeyHash, KeyColumns}},
};
use crate::hash_split::{Nesting, Split};
use crate::join_storage::partition_count;

const FRAME_ROWS: usize = 1024;

#[derive(Default)]
pub struct ReplayStats {
    build_frames: u64,
    probe_frames: u64,
    build_partition_rows: u64,
    peak_build_partition_rows: u64,
}

impl ReplayStats {
    pub fn start_build_partition(&mut self) {
        self.build_partition_rows = 0;
    }

    pub fn build_frame(&mut self, rows: usize) {
        self.build_frames = self.build_frames.saturating_add(1);
        self.build_partition_rows = self.build_partition_rows.saturating_add(rows as u64);
        self.peak_build_partition_rows = self.peak_build_partition_rows.max(self.build_partition_rows);
    }

    pub fn probe_frame(&mut self) {
        self.probe_frames = self.probe_frames.saturating_add(1);
    }

    pub fn record(&self, observation: &dyn crate::trace::OperatorObservation) {
        use crate::trace::OperatorCounter;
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
            LogicalType::List { kind: rtdb_value::logical::ListKind::List | rtdb_value::logical::ListKind::FixedSizeList(_), element } => compatible(element),
            LogicalType::Struct(fields) => fields.values().all(compatible),
            _ => false,
        }
    }
    schema.fields().iter().all(|field| compatible(&field.data_type))
}

pub fn layout_error() -> rtdb_value::error::Anomaly {
    invalid(crate::errors::JOIN_SPILL_LAYOUT, "Join spill input requires another Arrow layout")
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
        let bytes = logical_metadata.checked_mul(16).and_then(|size| size.checked_add(4096)).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(bytes)?;
        let fields = schema.fields().iter().map(|field| {
            rtdb_columnar::to_field(&field.name, &field.data_type)
        }).collect::<Result<Vec<_>>>()?;
        let batch_metadata = schema.len().checked_mul(size_of::<Column>())
            .and_then(|bytes| bytes.checked_add(logical_metadata)).ok_or_else(size_error)?;
        Ok(Self {
            physical: Arc::new(ArrowSchema::new(fields)),
            logical: Arc::new(schema.clone()),
            batch_metadata,
            _reservation: reservation,
        })
    }

    fn record(&self, source: &ColumnBatch, context: &dyn JoinWork) -> Result<Option<(RecordBatch, Vec<Arc<MemoryReservation>>, Arc<MemoryReservation>)>> {
        if source.columns.len() != self.logical.len() { return Ok(None); }
        let metadata = source.columns.len().checked_mul(192).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(metadata)?;
        let mut arrays = Vec::with_capacity(source.columns.len());
        let mut copied = Vec::new();
        for ((column, logical), target) in source.columns.iter().zip(self.logical.fields()).zip(self.physical.fields()) {
            let same_layout = |field: &arrow_schema::Field, ty: &LogicalType| {
                field.data_type() == target.data_type() && field.metadata() == target.metadata()
                    && ty.clone().maybe() == logical.data_type.clone().maybe()
            };
            let array = match column {
                Column::Arrow { array, field, logical: Some(ty) } if same_layout(field, ty) => Arc::clone(array),
                Column::Selected(selected) if selected.source_layouts().all(|(_, field, ty)| ty.is_some_and(|ty| same_layout(field, ty))) => {
                    let Some((array, charge)) = relayout_output(column, &logical.data_type, target, context.memory())? else {
                        return Ok(None);
                    };
                    copied.push(charge);
                    array
                }
                _ => return Ok(None),
            };
            if !target.is_nullable() && array.logical_null_count() != 0 { return Ok(None); }
            arrays.push(array);
        }
        let options = RecordBatchOptions::new().with_row_count(Some(source.len));
        let record = RecordBatch::try_new_with_options(Arc::clone(&self.physical), arrays, &options).map_err(|_| layout_error())?;
        Ok(Some((record, copied, reservation)))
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
        if marker == [3] {
            let record = reader.read_record(physical, batch_metadata)?
                .ok_or_else(|| invalid(crate::errors::JOIN_SPILL, "Join spill ended before its frame"))?;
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
        let rows = i64::try_from(batch.len).map_err(|_| size_error())?;
        self.block_rows = self.block_rows.checked_add(rows).ok_or_else(size_error)?;
        if self.block_rows > self.threshold {
            self.blocks = self.blocks.checked_add(1).ok_or_else(size_error)?;
            self.block_rows = 0;
        }

        let layout = if compatible_schema(&self.schema.logical) { self.schema.record(&batch, context)? } else { None };
        let Some((record, copied, reservation)) = layout else {
            self.flush(context).await?;
            return self.writer.write_columns(batch, Arc::clone(&self.schema.logical), context.memory()).await;
        };
        let record = SpillRecord { record, _source: batch, _copied: copied, _reservation: reservation };
        let rows = record.record.num_rows();
        let bytes = record.record.get_array_memory_size();
        if !self.queued.is_empty() && (self.queued_rows.saturating_add(rows) > FRAME_ROWS
            || self.queued_bytes.saturating_add(bytes) > context.memory().limit_bytes() / 16) {
            self.flush(context).await?;
        }
        self.queued_rows = self.queued_rows.checked_add(rows).ok_or_else(size_error)?;
        self.queued_bytes = self.queued_bytes.checked_add(bytes).ok_or_else(size_error)?;
        if self.queued.is_empty() { self.queued.reserve_exact(FRAME_ROWS); }
        self.queued.push(record);
        if self.queued_rows >= FRAME_ROWS { self.flush(context).await?; }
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
        let blocks = self.blocks.checked_add(usize::from(self.block_rows != 0)).ok_or_else(size_error)?;
        Ok(SpilledBlocks { file: finish_file(self.writer, total).await?, blocks, schema: self.schema })
    }
}

async fn finish_file(writer: SpillWriter, total: Option<&mut u64>) -> Result<Arc<SpillFile>> {
    let bytes = writer.plaintext_bytes()?;
    let file = writer.finish().await?;
    if let Some(total) = total { *total = total.saturating_add(bytes); }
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
        self.shuffle_with(minimum, context, None, move |batch, split, partitions| {
            partition_rows(batch.len, split, partitions, context, |row| hash(batch, row))
        }).await
    }

    pub async fn shuffle_keys(
        self, minimum: usize, context: &dyn JoinWork, positions: &[usize], shape: BatchShape, hashing: KeyHash,
        total: Option<&mut u64>,
    ) -> Result<Partitions> {
        self.shuffle_with(minimum, context, total, |batch, split, partitions| {
            if !positions.is_empty()
                && let Some(keys) = KeyColumns::projection(batch, positions).bind_typed(context)?
            {
                let _scratch = context.memory().reserve(batch.len.checked_mul(size_of::<u32>()).ok_or_else(size_error)?)?;
                let mut hashes = vec![0; batch.len];
                keys.hash_into(&mut hashes, context, hashing)?;
                return partition_rows(batch.len, split, partitions, context, |row| {
                    hashes.get(row).copied().ok_or_else(|| crate::broken("A shuffled row has no hash"))
                });
            }
            partition_rows(batch.len, split, partitions, context, |row| {
                hash_join_row(batch, row, positions, shape, hashing, context)
            })
        }).await
    }

    async fn shuffle_with(
        self, minimum: usize, context: &dyn JoinWork, total: Option<&mut u64>,
        partition: impl Fn(&ColumnBatch, Split, &mut [Vec<(usize, usize)>]) -> Result<()> + Send,
    ) -> Result<Partitions> {
        let memory = context.memory();
        let count = partition_count(self.blocks, minimum)?;
        let split = Split::of(count, 0)
            .ok_or_else(|| invalid(crate::errors::JOIN_PARTITIONS, "Join partitions must be a power of two"))?;
        let base = count.checked_mul(size_of::<Vec<SpillPosition>>()).and_then(|bytes| bytes.checked_add(512)).ok_or_else(size_error)?;
        let mut reservation = memory.reserve(base)?;
        let mut offsets = Vec::with_capacity(count);
        offsets.resize_with(count, Vec::new);
        let width = self.schema.logical.len();
        let _columns = memory.reserve(width.checked_mul(size_of::<usize>()).ok_or_else(size_error)?)?;
        let positions: Vec<_> = (0..width).collect();
        let mut input = context.spill_reader(&self.file).await?;
        let mut writer = context.create_spill().await?;
        while let Some(batch) = self.schema.read(&mut input, None).await? {
            let scratch = count.checked_mul(size_of::<Vec<(usize, usize)>>())
                .and_then(|bytes| batch.len.checked_mul(4 * size_of::<(usize, usize)>()).and_then(|rows| bytes.checked_add(rows)))
                .ok_or_else(size_error)?;
            let _picks = memory.reserve(scratch)?;
            let mut partitions = vec![Vec::new(); count];
            partition(&batch, split, &mut partitions)?;
            for (picks, offsets) in partitions.into_iter().zip(&mut offsets) {
                if picks.is_empty() { continue; }
                context.check_cancelled()?;
                let selected = gather_rows(&[&batch], &picks, &positions, GatherCustody::Compact, memory)?;
                let at = writer.position()?;
                if compatible_schema(&self.schema.logical)
                    && let Some((record, _copied, _reservation)) = self.schema.record(&selected, context)? {
                    let memory = Arc::clone(memory);
                    writer.apply(move |writer| {
                        let _owned = (selected, _copied, _reservation);
                        writer.write_single_join_record(&record, &memory)
                    }).await?;
                } else {
                    writer.write_columns(selected, Arc::clone(&self.schema.logical), memory).await?;
                }
                let lease = crate::sole(&mut reservation)?;
                lease.grow_to(lease.bytes().checked_add(4 * size_of::<SpillPosition>()).ok_or_else(size_error)?)?;
                offsets.push(at);
            }
        }
        Ok(Partitions { reader: context.spill_reader(&finish_file(writer, total).await?).await?, offsets, split, schema: self.schema, _reservation: reservation })
    }
}

fn partition_rows(
    rows: usize, split: Split, partitions: &mut [Vec<(usize, usize)>], context: &dyn JoinWork,
    hash: impl Fn(usize) -> Result<u32>,
) -> Result<()> {
    for row in 0..rows {
        context.check_cancelled_at(row)?;
        partitions.get_mut(split.part(hash(row)?))
            .ok_or_else(|| invalid(crate::errors::JOIN_SPILL, "Join spill partition is absent"))?
            .push((0, row));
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
            .ok_or_else(|| invalid(crate::errors::JOIN_PARTITIONS, "Join inputs are split by different hash bits"))
    }

    pub fn frames(&self, partition: usize) -> Result<usize> {
        self.offsets.get(partition).map(Vec::len)
            .ok_or_else(|| invalid(crate::errors::JOIN_SPILL, "Join spill partition is absent"))
    }

    pub async fn read(&mut self, partition: usize, frame: usize) -> Result<ColumnBatch> {
        let offset = self.offsets.get(partition).and_then(|frames| frames.get(frame))
            .ok_or_else(|| invalid(crate::errors::JOIN_SPILL, "Join spill frame is absent"))?;
        self.schema.read(&mut self.reader, Some(offset.clone())).await?
            .ok_or_else(|| invalid(crate::errors::JOIN_SPILL, "Join spill ended before its frame"))
    }
}

fn size_error() -> rtdb_value::error::Anomaly { invalid(crate::errors::JOIN_SIZE, "Join spill exceeds supported row or allocation bounds") }
