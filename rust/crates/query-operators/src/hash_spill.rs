use crate::BatchShape;
use std::{collections::VecDeque, mem::size_of, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::{credit::{Credit, FundedVec, try_reserve}, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use rtdb_plan::Schema;
use rtdb_value::error::Result;

use crate::{
    keys::{KeyWork, partition_hashes},
    hash_split::Split,
    spill::{SpillAccess, SpillFile, SpillPosition, SpillReader, SpillWriter},
};

const HASH_RADIX_BITS: u32 = 4;
const PARTITIONS: usize = 1 << HASH_RADIX_BITS;
const FRAME_ROWS: usize = 1024;

/// Keep the rest of the statement budget available for input, encoding, and the reducer's
/// transient allocations. The bound is based on free query bytes when the hash operator opens.
pub(crate) fn hash_memory(memory: &MemoryBudget) -> usize {
    memory.limit_bytes().saturating_sub(memory.used_bytes()) / 4
}

pub(crate) fn batch_cost(batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<usize> {
    Ok(batch.working_set_bytes(memory)?.saturating_add(size_of::<ColumnBatch>()))
}

#[derive(Clone)]
pub(crate) struct HashLayout {
    schema: Arc<Schema>,
    positions: Option<Arc<[usize]>>,
    shape: BatchShape,
    row_cost: usize,
}

impl HashLayout {
    pub(crate) fn set(schema: Arc<Schema>, shape: BatchShape) -> Self {
        Self { schema, positions: None, shape, row_cost: 192 }
    }

    pub(crate) fn groups(schema: Arc<Schema>, positions: Arc<[usize]>, shape: BatchShape, aggregates: usize) -> Self {
        Self { schema, positions: Some(positions), shape,
            row_cost: 192usize.saturating_add(64usize.saturating_mul(aggregates)) }
    }

    pub(crate) fn cost(&self, batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<usize> {
        Ok(batch_cost(batch, memory)?.saturating_add(batch.len.saturating_mul(self.row_cost)))
    }
}

pub(crate) enum BufferedInput {
    Memory(BufferedPages),
    Disk(PartitionFile),
}

pub(crate) struct BufferedPages {
    pages: VecDeque<ColumnBatch>,
    tail_error: Option<rtdb_value::error::Anomaly>,
    _reservation: Arc<MemoryReservation>,
}

impl BufferedPages {
    pub(crate) fn open(self) -> BoxBatchCursor { Box::new(self) }
}

#[async_trait]
impl BatchCursor for BufferedPages {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        match self.pages.pop_front() {
            Some(page) => Ok(Some(page)),
            None => self.tail_error.take().map_or(Ok(None), Err),
        }
    }
}

pub(crate) async fn buffer(
    input: BoxBatchCursor, layout: &HashLayout, limit: usize, work: &(dyn KeyWork + Send),
    spill: &SpillAccess,
) -> Result<BufferedInput> {
    let mut input = input;
    let mut buffered = BufferedPages { pages: VecDeque::new(), tail_error: None, _reservation: work.memory().reserve(0)? };
    let mut estimate = 0usize;
    loop {
        work.check_cancelled()?;
        if rtdb_effects::buggify!("query_operators::pause_hash_input") {
            rtdb_effects::yield_now().await;
        }
        let batch = match poll_nested_batch(input.as_mut()).await {
            Ok(Some(batch)) => batch,
            Ok(None) => break,
            Err(error) => {
                buffered.tail_error = Some(error);
                break;
            }
        };
        if batch.len == 0 { continue; }
        estimate = estimate.saturating_add(layout.cost(&batch, work.memory())?);
        let inventory = (buffered.pages.len() + 1).saturating_mul(2 * size_of::<ColumnBatch>());
        if (estimate > limit && (!buffered.pages.is_empty() || batch.len >= 128)) || crate::sole(&mut buffered._reservation)?.grow_to(inventory).is_err() {
            let mut writer = HashWriter::new(layout.clone(), spill, work.memory()).await?;
            while let Some(batch) = buffered.pages.pop_front() {
                writer.append(batch, work).await?;
            }
            writer.append(batch, work).await?;
            writer.extend(input, work).await?;
            return writer.finish(work).await.map(BufferedInput::Disk);
        }
        buffered.pages.push_back(batch);
    }
    Ok(BufferedInput::Memory(buffered))
}

#[derive(Default)]
struct Inventory {
    offsets: Vec<SpillPosition>,
    estimate: usize,
    first_hash: Option<u32>,
    varied: bool,
}

struct Manifest {
    partitions: [Inventory; PARTITIONS],
    reservation: Arc<MemoryReservation>,
}

pub(crate) struct HashWriter {
    writer: SpillWriter,
    layout: HashLayout,
    split: Split,
    manifest: Manifest,
    frames: [PendingFrame; PARTITIONS],
    pending_bytes: usize,
    buffer_limit: usize,
}

struct PendingFrame {
    pages: FundedVec<ColumnBatch>,
    rows: usize,
    bytes: usize,
}

/// The split of the first pass. A part that stays too large splits again by the next bits.
fn first_split() -> Result<Split> {
    Split::of(PARTITIONS, 0).ok_or_else(|| crate::broken("A hash has too few bits for the first parts"))
}

impl HashWriter {
    pub(crate) async fn new(layout: HashLayout, spill: &SpillAccess, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::split_by(layout, first_split()?, spill, memory).await
    }

    async fn split_by(layout: HashLayout, split: Split, spill: &SpillAccess, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(size_of::<Manifest>())?;
        let writer = spill.create(memory).await?;
        let buffer_limit = (hash_memory(memory) / 2).min(2 << 20);
        let frames = std::array::from_fn(|_| PendingFrame {
            pages: FundedVec::new_in(Credit::with_chunk(memory, 0).allocator()), rows: 0, bytes: 0,
        });
        Ok(Self { writer, layout, split, manifest: Manifest { partitions: Default::default(), reservation },
            frames, pending_bytes: 0, buffer_limit })
    }

    pub(crate) async fn extend(&mut self, mut input: BoxBatchCursor, work: &(dyn KeyWork + Send)) -> Result<()> {
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            self.append(batch, work).await?;
        }
        Ok(())
    }

    #[allow(clippy::indexing_slicing, reason = "Each split here has `PARTITIONS` parts, and `hashes` has one for each row.")]
    pub(crate) async fn append(&mut self, batch: ColumnBatch, work: &(dyn KeyWork + Send)) -> Result<()> {
        if batch.len == 0 { return Ok(()); }
        work.check_cancelled()?;
        let memory = work.memory();
        let _fields = memory.reserve(batch.columns.len().saturating_mul(size_of::<usize>()))?;
        let fields: Vec<_> = (0..batch.columns.len()).collect();
        for start in (0..batch.len).step_by(FRAME_ROWS) {
            let count = (batch.len - start).min(FRAME_ROWS);
            let window = batch.try_clone(memory)?.slice(start, count, memory)?;
            let scratch = count.saturating_mul(size_of::<u32>() + 4 * size_of::<(usize, usize)>());
            let _reservation = memory.reserve(scratch)?;
            let mut hashes = vec![0; count];
            partition_hashes(&window, self.layout.positions.as_deref(), self.layout.shape, &mut hashes, work)?;
            let mut picks: [Vec<(usize, usize)>; PARTITIONS] = Default::default();
            for (row, hash) in hashes.iter_mut().enumerate() {
                // A bijective mix improves distribution of low-entropy keys without changing equality.
                *hash ^= *hash >> 16;
                *hash = hash.wrapping_mul(0x7feb_352d);
                *hash ^= *hash >> 15;
                picks[self.split.part(*hash)].push((0, row));
            }
            for (index, positions) in picks.into_iter().enumerate() {
                if positions.is_empty() { continue; }
                work.check_cancelled()?;
                let inventory = &mut self.manifest.partitions[index];
                for &(_, row) in &positions {
                    let first = inventory.first_hash.get_or_insert(hashes[row]);
                    inventory.varied |= *first != hashes[row];
                }
                if self.frames[index].rows + positions.len() > FRAME_ROWS {
                    self.flush(index, work).await?;
                }
                let selected = gather_rows(&[&window], &positions, &fields, GatherCustody::Compact, memory)?;
                let bytes = batch_cost(&selected, memory)?;
                let frame = &mut self.frames[index];
                try_reserve(&mut frame.pages, 1)?;
                frame.pages.push(selected);
                frame.rows += positions.len();
                frame.bytes = frame.bytes.saturating_add(bytes);
                self.pending_bytes = self.pending_bytes.saturating_add(bytes);

                if frame.rows == FRAME_ROWS || rtdb_effects::buggify!("query_operators::flush_partial_partition") {
                    self.flush(index, work).await?;
                }
                while self.pending_bytes > self.buffer_limit {
                    let (largest, _) = self.frames.iter().enumerate().max_by_key(|(_, frame)| frame.bytes)
                        .ok_or_else(|| crate::broken("A hash spill has no partitions"))?;
                    self.flush(largest, work).await?;
                }
            }
        }
        Ok(())
    }

    #[allow(clippy::indexing_slicing, reason = "Partition numbers are below `PARTITIONS`.")]
    async fn flush(&mut self, index: usize, work: &(dyn KeyWork + Send)) -> Result<()> {
        let frame = &mut self.frames[index];
        if frame.rows == 0 { return Ok(()); }
        work.check_cancelled()?;
        let memory = work.memory();
        let batch = if frame.pages.len() == 1 && let Some(page) = frame.pages.pop() {
            page
        } else {
            let width = self.layout.schema.len();
            let scratch = frame.rows * size_of::<(usize, usize)>()
                + frame.pages.len() * size_of::<&ColumnBatch>() + width * size_of::<usize>();
            let _reservation = memory.reserve(scratch)?;
            let pages = frame.pages.iter().collect::<Vec<_>>();
            let picks = pages.iter().enumerate().flat_map(|(page, batch)| (0..batch.len).map(move |row| (page, row)))
                .collect::<Vec<_>>();
            let fields: Vec<_> = (0..width).collect();
            let batch = gather_rows(&pages, &picks, &fields, GatherCustody::Compact, memory)?;
            frame.pages.clear();
            batch
        };
        self.pending_bytes -= frame.bytes;
        frame.bytes = 0;
        frame.rows = 0;
        let at = self.writer.position()?;
        let estimate = self.layout.cost(&batch, memory)?;
        let reservation = crate::sole(&mut self.manifest.reservation)?;
        reservation.grow_to(reservation.bytes().checked_add(2 * size_of::<SpillPosition>()).ok_or_else(rtdb_columnar::size_error)?)?;
        if rtdb_effects::buggify!("query_operators::delay_partition_write") {
            rtdb_effects::yield_now().await;
        }
        self.writer.write_columns(batch, Arc::clone(&self.layout.schema), memory).await?;
        let inventory = &mut self.manifest.partitions[index];
        inventory.estimate = inventory.estimate.saturating_add(estimate);
        inventory.offsets.push(at);
        Ok(())
    }

    pub(crate) async fn finish(mut self, work: &(dyn KeyWork + Send)) -> Result<PartitionFile> {
        for index in 0..PARTITIONS { self.flush(index, work).await?; }
        Ok(PartitionFile { file: self.writer.finish().await?, manifest: Arc::new(self.manifest), width: self.layout.schema.len() })
    }
}

pub(crate) struct PartitionFile {
    file: Arc<SpillFile>,
    manifest: Arc<Manifest>,
    width: usize,
}

impl PartitionFile {
    fn partition(&self, index: usize) -> PartitionInput {
        PartitionInput { file: Arc::clone(&self.file), manifest: Arc::clone(&self.manifest), index, width: self.width }
    }
}

struct PartitionInput {
    file: Arc<SpillFile>,
    manifest: Arc<Manifest>,
    index: usize,
    width: usize,
}

impl PartitionInput {
    #[allow(clippy::indexing_slicing, reason = "Partition numbers are below `PARTITIONS`.")]
    fn inventory(&self) -> &Inventory { &self.manifest.partitions[self.index] }

    fn open(self, spill: &SpillAccess, work: &dyn BatchWork) -> BoxBatchCursor {
        Box::new(PartitionReader { input: self, next: 0, reader: None, spill: spill.clone(), memory: Arc::clone(work.memory()) })
    }
}

struct PartitionReader {
    input: PartitionInput,
    next: usize,
    reader: Option<SpillReader>,
    spill: SpillAccess,
    memory: Arc<MemoryBudget>,
}

#[async_trait]
impl BatchCursor for PartitionReader {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(at) = self.input.inventory().offsets.get(self.next).cloned() else { return Ok(None); };
        if rtdb_effects::buggify!("query_operators::delay_partition_replay") {
            rtdb_effects::yield_now().await;
        }
        let reader = match &mut self.reader {
            Some(reader) => reader,
            empty => empty.insert(self.spill.reader(&self.input.file, Arc::clone(&self.memory)).await?),
        };
        let width = self.input.width;
        let batch = reader.apply(move |reader| {
            reader.seek(&at)?;
            reader.read_columns(width)?.ok_or_else(|| crate::invalid(crate::errors::INVALID_SPILL, "Hash spill frame is absent"))
        }).await?;
        self.next += 1;
        Ok(Some(batch))
    }
}

/// A depth-first walk over corresponding partitions of one or more inputs, refining a large
/// bucket by the remaining hash bits before opening its in-memory operator.
pub(crate) struct HashPartitions<const INPUTS: usize> {
    pending: Vec<(Split, [PartitionInput; INPUTS])>,
    layouts: [HashLayout; INPUTS],
    spill: SpillAccess,
    limit: usize,
    _reservation: Arc<MemoryReservation>,
}

impl<const INPUTS: usize> HashPartitions<INPUTS> {
    pub(crate) fn new(
        files: [PartitionFile; INPUTS], layouts: [HashLayout; INPUTS], spill: SpillAccess,
        limit: usize, memory: &Arc<MemoryBudget>,
    ) -> Result<Self> {
        let capacity = PARTITIONS + (u32::BITS / HASH_RADIX_BITS - 1) as usize * (PARTITIONS - 1);
        let reservation = memory.reserve(capacity.saturating_mul(size_of::<(Split, [PartitionInput; INPUTS])>()))?;
        let mut pending = Vec::with_capacity(capacity);
        Self::push(&mut pending, first_split()?, &files);
        Ok(Self { pending, layouts, spill, limit, _reservation: reservation })
    }

    #[allow(clippy::indexing_slicing, reason = "Partition numbers are below `PARTITIONS`.")]
    fn push(pending: &mut Vec<(Split, [PartitionInput; INPUTS])>, split: Split, files: &[PartitionFile; INPUTS]) {
        for index in (0..PARTITIONS).rev() {
            if files.iter().all(|file| file.manifest.partitions[index].offsets.is_empty()) { continue; }
            pending.push((split, files.each_ref().map(|file| file.partition(index))));
        }
    }

    pub(crate) async fn next(&mut self, work: &(dyn KeyWork + Send)) -> Result<Option<[BoxBatchCursor; INPUTS]>> {
        while let Some((split, inputs)) = self.pending.pop() {
            work.check_cancelled()?;
            let estimate = inputs.iter().fold(0usize, |total, input| total.saturating_add(input.inventory().estimate));
            let first = inputs.iter().find_map(|input| input.inventory().first_hash);
            let varied = inputs.iter().map(PartitionInput::inventory)
                .any(|inventory| inventory.varied || inventory.first_hash.is_some_and(|hash| Some(hash) != first));
            let Some(next) = split.next().filter(|_| estimate > self.limit && varied) else {
                return Ok(Some(inputs.map(|input| input.open(&self.spill, work))));
            };
            let mut files = Vec::with_capacity(INPUTS);
            for (input, layout) in inputs.into_iter().zip(&self.layouts) {
                let mut writer = HashWriter::split_by(layout.clone(), next, &self.spill, work.memory()).await?;
                writer.extend(input.open(&self.spill, work), work).await?;
                files.push(writer.finish(work).await?);
            }
            let files: [PartitionFile; INPUTS] = files.try_into()
                .map_err(|_| crate::broken("A partition round has not one file per input"))?;
            Self::push(&mut self.pending, next, &files);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::aggregate::{AggregateWork, fixtures::{TestExecution, TestOptions}};
    use rtdb_plan::{ColumnId, Field};
    use rtdb_value::{logical::{LogicalType, ScalarType}, value::Value};

    #[tokio::test]
    async fn small_partition_writes_accumulate_to_full_frames_and_flush_the_tail() {
        let work = TestExecution::new(TestOptions::default(), 1 << 26);
        let schema = Arc::new(Schema::new(vec![Field {
            id: ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }]).unwrap());
        let spill = work.spill_access();
        let mut writer = HashWriter::new(HashLayout::set(schema, BatchShape::Native), &spill, work.memory()).await.unwrap();
        for _ in 0..17 {
            let batch = ColumnBatch::from_rows(&vec![vec![Value::I64(5)]; 64], work.memory()).unwrap();
            writer.append(batch, &work).await.unwrap();
        }
        let file = writer.finish(&work).await.unwrap();
        let index = file.manifest.partitions.iter().position(|inventory| !inventory.offsets.is_empty()).unwrap();
        assert_eq!(file.manifest.partitions[index].offsets.len(), 2);
        let mut replay = file.partition(index).open(&spill, &work);
        assert_eq!(replay.next_batch().await.unwrap().unwrap().len, FRAME_ROWS);
        assert_eq!(replay.next_batch().await.unwrap().unwrap().len, 64);
        assert!(replay.next_batch().await.unwrap().is_none());
    }
}
