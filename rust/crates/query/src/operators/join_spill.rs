use super::BatchShape;
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{mem::size_of, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, RecordBatchOptions};
use arrow_schema::{Schema as ArrowSchema, SchemaRef};
use rtdb_budget::credit::{Credit, FundedVec, try_reserve};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_budget::paid::PaidVec;
use rtdb_ipc::RecordSpans;
use rtdb_plan::Schema;
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::error::Result};

use {
    super::{operator_work::JoinWork, invalid, join_key::hash_join_page, keys::KeyHash, spill::{BlockingReader, BlockingWriter, SpillFile, SpillPosition, SpillReader, SpillWriter}},
    rtdb_columnar::{Column, ColumnBatch, relayout_output},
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
    use LogicalType::{List, Maybe, Scalar, Struct};
    let same_type = match (ty, logical) {
        (Maybe(inner), plain @ (Scalar(_) | List { .. } | Struct(_)))
        | (plain @ (Scalar(_) | List { .. } | Struct(_)), Maybe(inner)) => inner.as_ref() == plain,
        _ => ty == logical || ty.clone().maybe() == logical.clone().maybe(),
    };
    step::same_layout(field.data_type() == target.data_type(), field.metadata() == target.metadata(), same_type)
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
    physical: Option<SchemaRef>,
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
            physical: compatible_schema(schema).then(|| Arc::new(ArrowSchema::new(fields))),
            logical: Arc::new(schema.clone()),
            batch_metadata,
            _reservation: reservation,
        })
    }

    /// The batch as one Arrow record, or `None` where some type or column of it has no fixed layout.
    fn record(&self, source: &ColumnBatch, context: &dyn JoinWork) -> Result<Option<LaidOut>> {
        let Some(physical) = &self.physical else { return Ok(None) };
        if source.columns.len() != self.logical.len() { return Ok(None); }
        let metadata = step::record_bytes(source.columns.len()).ok_or_else(size_error)?;
        let reservation = context.memory().reserve(metadata)?;
        let mut copied = Vec::new();
        let Some(arrays) = self.arrays(physical, source, context.memory(), &mut copied)? else { return Ok(None); };
        let options = RecordBatchOptions::new().with_row_count(Some(source.len));
        let record = RecordBatch::try_new_with_options(Arc::clone(physical), arrays, &options).map_err(|_| layout_error())?;
        Ok(Some((record, copied, reservation)))
    }

    /// An array for each column of `source`, or `None` where one cannot be written in its spilled form.
    fn arrays(
        &self, physical: &ArrowSchema, source: &ColumnBatch, memory: &Arc<MemoryBudget>, copied: &mut Vec<Arc<MemoryReservation>>,
    ) -> Result<Option<Vec<ArrayRef>>> {
        let mut arrays = Vec::with_capacity(source.columns.len());
        for ((column, logical), target) in source.columns.iter().zip(self.logical.fields()).zip(physical.fields()) {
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

    async fn write_indexed_part(
        &self, selected: ColumnBatch, writer: &mut SpillWriter, context: &dyn JoinWork,
        offsets: &mut FundedVec<SpillPosition>,
    ) -> Result<()> {
        let at = writer.position()?;
        try_reserve(offsets, 1)?;
        self.write_part(selected, writer, context).await?;
        offsets.push(at);
        Ok(())
    }

    async fn read(&self, reader: &mut SpillReader, at: Option<SpillPosition>) -> Result<Option<ColumnBatch>> {
        let physical = self.physical.clone();
        let width = self.logical.len();
        let batch_metadata = self.batch_metadata;
        reader.apply(move |reader| {
            if let Some(position) = at { reader.seek(&position)?; }
            match physical {
                Some(schema) => Self::read_blocking(reader, &schema, batch_metadata, width),
                None => reader.read_columns(width),
            }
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

impl SpillRecord {
    fn write_single(&self, writer: &mut BlockingWriter, memory: &Arc<MemoryBudget>) -> Result<()> {
        writer.write_single_join_record(&self.record, memory)
    }
}

pub struct BlockWriter {
    writer: SpillWriter,
    schema: SpillSchema,
    blocks: usize,
    block_rows: i64,
    threshold: i64,
    queued: PaidVec<SpillRecord>,
    queued_rows: usize,
    queued_bytes: usize,
}

impl BlockWriter {
    pub async fn new(schema: &Schema, context: &dyn JoinWork) -> Result<Self> {
        Ok(Self {
            writer: context.create_spill().await?,
            schema: SpillSchema::new(schema, context)?,
            blocks: 0,
            block_rows: 0,
            threshold: context.join_build_rows(),
            queued: PaidVec::new(context.memory()),
            queued_rows: 0,
            queued_bytes: 0,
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
        if step::frame_full(rows, FRAME_ROWS) {
            if !self.queued.is_empty() { self.flush(context).await?; }
            context.check_cancelled()?;
            let memory = Arc::clone(context.memory());
            return self.writer.apply(move |writer| record.write_single(writer, &memory)).await;
        }
        let bytes = record.record.get_array_memory_size();
        let too_long = step::passes(self.queued_rows, rows, FRAME_ROWS);
        let too_large = step::passes(self.queued_bytes, bytes, context.memory().limit_bytes() / 16);
        if step::writes_first(self.queued.len(), too_long, too_large) { self.flush(context).await?; }
        let queued_rows = self.queued_rows.checked_add(rows).ok_or_else(size_error)?;
        let queued_bytes = self.queued_bytes.checked_add(bytes).ok_or_else(size_error)?;
        self.queued.room_for(1)?;
        self.queued.push(record)?;
        self.queued_rows = queued_rows;
        self.queued_bytes = queued_bytes;
        if step::frame_full(self.queued_rows, FRAME_ROWS) { self.flush(context).await?; }
        Ok(())
    }

    async fn flush(&mut self, context: &dyn JoinWork) -> Result<()> {
        context.check_cancelled()?;
        let Some(first) = self.queued.first() else { return Ok(()) };
        let schema = first.record.schema();
        let mut queued = std::mem::replace(&mut self.queued, PaidVec::new(context.memory()));
        let memory = Arc::clone(context.memory());
        self.queued = self.writer.apply(move |writer| {
            match queued.as_ref() {
                [record] => record.write_single(writer, &memory)?,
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
            queued.truncate(0);
            Ok(queued)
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
    pub async fn shuffle_keys(
        self, minimum: usize, context: &dyn JoinWork, keys: &[usize], shape: BatchShape, hashing: KeyHash,
        total: Option<&mut u64>,
    ) -> Result<Partitions> {
        let memory = context.memory();
        let count = partition_count(self.blocks, minimum)?;
        let split = Split::of(count, 0)
            .ok_or_else(|| invalid(super::errors::JOIN_PARTITIONS, "Join partitions must be a power of two"))?;
        let base = step::charge_bytes(count, size_of::<FundedVec<SpillPosition>>(), 512).ok_or_else(size_error)?;
        let reservation = memory.reserve(base)?;
        let credit = Credit::with_chunk(memory, 0);
        let mut offsets = Vec::with_capacity(count);
        offsets.resize_with(count, || FundedVec::new_in(credit.allocator()));
        let width = self.schema.logical.len();
        let _columns = memory.reserve(width.checked_mul(size_of::<usize>()).ok_or_else(size_error)?)?;
        let positions: Vec<_> = (0..width).collect();
        let mut input = context.spill_reader(&self.file).await?;
        let mut writer = context.create_spill().await?;
        while let Some(batch) = self.schema.read(&mut input, None).await? {
            let hash_charge = memory.reserve(super::join_key::hash_bytes(batch.len).ok_or_else(size_error)?)?;
            let mut hashes = Vec::with_capacity(batch.len);
            hash_join_page(&batch, keys, shape, hashing, context, &mut hashes)?;
            if let Some(index) = split.whole(&hashes) {
                drop((hashes, hash_charge));
                context.check_cancelled()?;
                let part = offsets.get_mut(index).ok_or_else(|| super::broken("A spill page has no destination part"))?;
                self.schema.write_indexed_part(batch, &mut writer, context, part).await?;
                continue;
            }
            let _scratch = memory.reserve(deal_scratch(count, batch.len)?)?;
            let parts = split.deal(0, &hashes);
            drop((hashes, hash_charge));
            for (picks, offsets) in parts.into_iter().zip(&mut offsets) {
                if picks.is_empty() { continue; }
                context.check_cancelled()?;
                let selected = gather_rows(&[&batch], &picks, &positions, GatherCustody::Compact, memory)?;
                self.schema.write_indexed_part(selected, &mut writer, context, offsets).await?;
            }
        }
        Ok(Partitions { reader: context.spill_reader(&finish_file(writer, total).await?).await?, offsets, split, schema: self.schema, _reservation: reservation })
    }
}

/// The scratch to deal `rows` rows to `count` parts.
fn deal_scratch(count: usize, rows: usize) -> Result<usize> {
    step::deal_bytes(count, size_of::<Vec<(usize, usize)>>(), rows, 4 * size_of::<(usize, usize)>())
        .ok_or_else(size_error)
}

pub struct Partitions {
    reader: SpillReader,
    offsets: Vec<FundedVec<SpillPosition>>,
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
        self.offsets.get(partition).map(|frames| frames.len())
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

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_storage_encoding::value::Value;
    use rtdb_unit_store::cache::BufferPool;
    use rtdb_value::timestamp::Timestamp;
    use std::collections::BTreeMap;
    use tokio_util::sync::CancellationToken;

    #[test]
    fn spill_layout_relaxes_only_the_top_level_nullability() {
        let scalar = LogicalType::Scalar(ScalarType::I64);
        let types = [
            LogicalType::Nothing, LogicalType::Null, scalar.clone(), scalar.clone().maybe(),
            LogicalType::list(scalar.clone()), LogicalType::list(scalar.clone()).maybe(), LogicalType::list(scalar.maybe()),
        ];
        for left in &types {
            let field = rtdb_columnar::to_field("left", left).unwrap();
            for right in &types {
                let target = rtdb_columnar::to_field("right", right).unwrap();
                let expected = field.data_type() == target.data_type() && field.metadata() == target.metadata()
                    && left.clone().maybe() == right.clone().maybe();
                assert_eq!(fits_layout(&field, left, &target, right), expected);
            }
        }
    }

    fn spill_context(memory: &Arc<MemoryBudget>) -> Arc<crate::QueryContext> {
        let database = crate::DatabaseSnapshot::without_partitions(
            Arc::new(BufferPool::in_memory(1 << 20, rtdb_effects::system::monotonic())), crate::open_source,
        );
        let catalog = crate::CatalogSnapshot::new("xtdb", BTreeMap::from([("xtdb".into(), database)])).unwrap();
        crate::QueryContext::new(
            catalog, Arc::clone(memory), Timestamp(0), "UTC", rtdb_domain::scope::ScopeFilter::Database,
            crate::QueryOptions::default(), &CancellationToken::new(),
        ).unwrap()
    }

    #[tokio::test]
    async fn a_spill_without_a_fixed_schema_replays_the_page_schema() {
        let memory = MemoryBudget::new(1 << 24);
        let context = spill_context(&memory);
        let baseline = memory.used_bytes();
        let value = Value::instant(37, rtdb_storage_encoding::logical::TimeUnit::Microsecond, "UTC");
        let key = rtdb_plan::Binder::default().field("time", None, value.logical_type()).unwrap();
        let schema = Schema::new(vec![key]).unwrap();
        let mut columns = BlockWriter::new(&schema, context.as_ref()).await.unwrap();
        assert!(columns.schema.physical.is_none());
        let page = ColumnBatch::from_rows(&[vec![value.clone()]], &memory).unwrap();
        columns.append(page, context.as_ref()).await.unwrap();
        let blocks = columns.finish(context.as_ref()).await.unwrap();
        let mut reader = context.spill_reader(&blocks.file).await.unwrap();
        let page = blocks.schema.read(&mut reader, None).await.unwrap().unwrap();
        assert_eq!(page.columns[0].value(0).unwrap(), value);
        assert!(blocks.schema.read(&mut reader, None).await.unwrap().is_none());
        drop((page, reader, blocks));
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(memory.used_bytes(), baseline);
    }

    #[tokio::test]
    async fn whole_join_frames_skip_queue_storage_and_preserve_the_tail_on_either_side() {
        let memory = MemoryBudget::new(1 << 24);
        let context = spill_context(&memory);
        let key = rtdb_plan::Binder::default().field("k", None, LogicalType::Scalar(ScalarType::I64)).unwrap();
        let schema = Schema::new(vec![key]).unwrap();
        let baseline = memory.used_bytes();
        let mut writer = BlockWriter::new(&schema, context.as_ref()).await.unwrap();
        assert!(writer.schema.physical.is_some());
        let page = |value, rows| ColumnBatch::from_rows(&vec![vec![Value::I64(value)]; rows], &memory).unwrap();
        assert_eq!(writer.queued.capacity(), 0);
        writer.append(page(1, FRAME_ROWS), context.as_ref()).await.unwrap();
        assert_eq!(writer.queued.capacity(), 0);
        writer.append(page(2, 1), context.as_ref()).await.unwrap();
        writer.append(page(3, 1), context.as_ref()).await.unwrap();
        assert_eq!(writer.queued.len(), 2);
        assert!(writer.queued.capacity() < FRAME_ROWS);
        writer.append(page(4, FRAME_ROWS + 1), context.as_ref()).await.unwrap();
        assert!(writer.queued.is_empty());
        writer.append(page(5, 1), context.as_ref()).await.unwrap();
        let blocks = writer.finish(context.as_ref()).await.unwrap();
        let mut reader = context.spill_reader(&blocks.file).await.unwrap();
        for (len, first, last) in [(FRAME_ROWS, 1, 1), (2, 2, 3), (FRAME_ROWS + 1, 4, 4), (1, 5, 5)] {
            let page = blocks.schema.read(&mut reader, None).await.unwrap().unwrap();
            assert_eq!(page.len, len);
            assert_eq!(page.columns[0].value(0).unwrap(), Value::I64(first));
            assert_eq!(page.columns[0].value(len - 1).unwrap(), Value::I64(last));
        }
        assert!(blocks.schema.read(&mut reader, None).await.unwrap().is_none());
        drop(reader);
        let mut parts = blocks.shuffle_keys(4, context.as_ref(), &[0], BatchShape::Native, KeyHash::join("UTC"), None).await.unwrap();
        let capacity: usize = parts.offsets.iter().map(|frames| frames.capacity()).sum();
        assert_eq!(parts.offsets[0].allocator().credit().reserved_bytes(), capacity * size_of::<SpillPosition>());
        let mut counts = BTreeMap::new();
        for part in 0..parts.count() {
            for frame in 0..parts.frames(part).unwrap() {
                let page = parts.read(part, frame).await.unwrap();
                for row in 0..page.len {
                    let Value::I64(key) = page.columns[0].value(row).unwrap() else { panic!("Expected an integer") };
                    *counts.entry(key).or_insert(0usize) += 1;
                }
            }
        }
        assert_eq!(counts, BTreeMap::from([(1, FRAME_ROWS), (2, 1), (3, 1), (4, FRAME_ROWS + 1), (5, 1)]));
        drop(parts);
        crate::test_support::assert_spill_released(|| context.spill_bytes()).await;
        assert_eq!(memory.used_bytes(), baseline);
    }
}
