use super::BatchShape;
use std::{collections::VecDeque, mem::size_of, sync::Arc};

use async_trait::async_trait;
use rtdb_budget::{credit::{Credit, FundedVec, try_reserve}, memory::{MemoryBudget, MemoryReservation}};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, poll_nested_batch};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use rtdb_plan::Schema;
use rtdb_value::error::Result;

use super::{
    keys::{KeyWork, partition_hashes},
    frame_fill::{FRAME_ROWS, Fill, overfull},
    hash_split::{Hashes, Split},
    spill::{SpillAccess, SpillFile, SpillPosition, SpillReader, SpillWriter},
};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod hash_spill_step;
use hash_spill_step as step;

const HASH_RADIX_BITS: u32 = 4;
const PARTITIONS: usize = 1 << HASH_RADIX_BITS;

/// Keep the rest of the statement budget available for input, encoding, and the reducer's
/// transient allocations. The bound is based on free query bytes when the hash operator opens.
pub(crate) fn hash_memory(memory: &MemoryBudget) -> usize {
    step::quarter_left(memory.limit_bytes(), memory.used_bytes())
}

pub(crate) fn batch_cost(batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<usize> {
    Ok(step::sum(batch.working_set_bytes(memory)?, size_of::<ColumnBatch>()))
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
        Self { schema, positions: None, shape, row_cost: step::group_cost(0) }
    }

    pub(crate) fn groups(schema: Arc<Schema>, positions: Arc<[usize]>, shape: BatchShape, aggregates: usize) -> Self {
        Self { schema, positions: Some(positions), shape, row_cost: step::group_cost(aggregates) }
    }

    pub(crate) fn cost(&self, batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<usize> {
        Ok(step::rows_cost(batch_cost(batch, memory)?, batch.len, self.row_cost))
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

    /// Whether the budget covers the list of pages with one more.
    fn holds_one_more(&mut self) -> Result<bool> {
        let inventory = step::product(self.pages.len() + 1, 2 * size_of::<ColumnBatch>());
        Ok(super::sole(&mut self._reservation)?.cover(inventory).is_ok())
    }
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
        if rtdb_buggify::buggify!("query_operators::pause_hash_input") {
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
        estimate = step::sum(estimate, layout.cost(&batch, work.memory())?);
        if step::leaves_memory(estimate, limit, buffered.pages.len(), batch.len) || !buffered.holds_one_more()? {
            return write_out(buffered.pages, batch, input, layout, work, spill).await.map(BufferedInput::Disk);
        }
        buffered.pages.push_back(batch);
    }
    Ok(BufferedInput::Memory(buffered))
}

/// Writes the pages in memory, then `batch`, then the rest of the input.
async fn write_out(
    mut pages: VecDeque<ColumnBatch>, batch: ColumnBatch, rest: BoxBatchCursor, layout: &HashLayout,
    work: &(dyn KeyWork + Send), spill: &SpillAccess,
) -> Result<PartitionFile> {
    let mut writer = HashWriter::new(layout.clone(), spill, work.memory()).await?;
    while let Some(page) = pages.pop_front() {
        writer.append(page, work).await?;
    }
    writer.append(batch, work).await?;
    writer.extend(rest, work).await?;
    writer.finish(work).await
}

struct Inventory {
    offsets: FundedVec<SpillPosition>,
    estimate: usize,
    hashes: Hashes,
}

struct Manifest {
    partitions: [Inventory; PARTITIONS],
    _reservation: Arc<MemoryReservation>,
}

pub(crate) struct HashWriter {
    writer: SpillWriter,
    layout: HashLayout,
    split: Split,
    manifest: Manifest,
    /// The pages of each part that no frame has yet, and how much they hold.
    pages: [FundedVec<ColumnBatch>; PARTITIONS],
    fills: [Fill; PARTITIONS],
    buffer_limit: usize,
}

/// The split of the first pass. A part that stays too large splits again by the next bits.
fn first_split() -> Result<Split> {
    Split::of(PARTITIONS, 0).ok_or_else(|| super::broken("A hash has too few bits for the first parts"))
}

impl HashWriter {
    pub(crate) async fn new(layout: HashLayout, spill: &SpillAccess, memory: &Arc<MemoryBudget>) -> Result<Self> {
        Self::split_by(layout, first_split()?, spill, memory).await
    }

    async fn split_by(layout: HashLayout, split: Split, spill: &SpillAccess, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let reservation = memory.reserve(size_of::<Manifest>())?;
        let writer = spill.create(memory).await?;
        let buffer_limit = step::held_limit(hash_memory(memory));
        let credit = Credit::with_chunk(memory, 0);
        let pages = std::array::from_fn(|_| FundedVec::new_in(credit.allocator()));
        let partitions = std::array::from_fn(|_| Inventory {
            offsets: FundedVec::new_in(credit.allocator()), estimate: 0, hashes: Hashes::none(),
        });
        Ok(Self { writer, layout, split, manifest: Manifest { partitions, _reservation: reservation },
            pages, fills: [Fill::empty(); PARTITIONS], buffer_limit })
    }

    pub(crate) async fn extend(&mut self, mut input: BoxBatchCursor, work: &(dyn KeyWork + Send)) -> Result<()> {
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            self.append(batch, work).await?;
        }
        Ok(())
    }

    pub(crate) async fn append(&mut self, batch: ColumnBatch, work: &(dyn KeyWork + Send)) -> Result<()> {
        if batch.len == 0 { return Ok(()); }
        work.check_cancelled()?;
        let memory = work.memory();
        let _fields = memory.reserve(step::product(batch.columns.len(), size_of::<usize>()))?;
        let fields: Vec<_> = (0..batch.columns.len()).collect();
        if batch.len <= FRAME_ROWS { return self.append_window(batch, &fields, work).await; }
        for start in (0..batch.len).step_by(FRAME_ROWS) {
            let count = step::window_rows(batch.len, start, FRAME_ROWS);
            let window = batch.try_clone(memory)?.slice(start, count, memory)?;
            self.append_window(window, &fields, work).await?;
        }
        Ok(())
    }

    /// Deals one window to its parts.
    async fn append_window(
        &mut self, window: ColumnBatch, fields: &[usize], work: &(dyn KeyWork + Send),
    ) -> Result<()> {
        let count = window.len;
        let _hashes = work.memory().reserve(step::product(count, size_of::<u32>()))?;
        let mut hashes = vec![0; count];
        partition_hashes(&window, self.layout.positions.as_deref(), self.layout.shape, &mut hashes, work)?;
        for hash in &mut hashes { *hash = step::mixed(*hash); }
        if let Some(index) = self.split.whole(&hashes) {
            return self.append_part(index, hashes.into_iter(), || {
                let complete = window.columns.iter().all(|column| {
                    matches!(column, rtdb_columnar::Column::Arrow { array, .. } if array.len() == count)
                });
                if complete && window.filter_slice_fits(0..count, work.memory()) { return Ok(window); }
                let _picks = work.memory().reserve(step::product(count, size_of::<(usize, usize)>()))?;
                let positions = (0..count).map(|row| (0, row)).collect::<Vec<_>>();
                gather_rows(&[&window], &positions, fields, GatherCustody::Compact, work.memory())
            }, work).await;
        }
        let scratch = step::rows_cost(
            PARTITIONS * size_of::<Vec<(usize, usize)>>(), count, 4 * size_of::<(usize, usize)>(),
        );
        let _reservation = work.memory().reserve(scratch)?;
        let parts = self.split.deal(0, &hashes);
        for (index, positions) in parts.into_iter().enumerate() {
            if positions.is_empty() { continue; }
            #[allow(clippy::indexing_slicing, reason = "The split names only rows with a hash.")]
            let keys = positions.iter().map(|&(_, row)| hashes[row]);
            self.append_part(index, keys, || {
                gather_rows(&[&window], &positions, fields, GatherCustody::Compact, work.memory())
            }, work).await?;
        }
        Ok(())
    }

    /// Make room before acquiring the next page of this part.
    #[allow(clippy::indexing_slicing, reason = "Each split here has `PARTITIONS` parts.")]
    async fn append_part(
        &mut self, index: usize, hashes: impl ExactSizeIterator<Item = u32> + Send, select: impl FnOnce() -> Result<ColumnBatch> + Send,
        work: &(dyn KeyWork + Send),
    ) -> Result<()> {
        work.check_cancelled()?;
        let memory = work.memory();
        let rows = hashes.len();
        let inventory = &mut self.manifest.partitions[index];
        inventory.hashes = hashes.fold(inventory.hashes, Hashes::with);
        if self.fills[index].with(rows, 0).is_none() {
            self.flush(index, work).await?;
        }
        let selected = select()?;
        let bytes = batch_cost(&selected, memory)?;
        let fill = self.fills[index].with(rows, bytes)
            .ok_or_else(|| super::broken("A part of a hash spill has more rows than a frame"))?;
        try_reserve(&mut self.pages[index], 1)?;
        self.pages[index].push(selected);
        self.fills[index] = fill;

        if step::fills_frame(fill.rows, FRAME_ROWS) || rtdb_buggify::buggify!("query_operators::flush_partial_partition") {
            self.flush(index, work).await?;
        }
        while let Some(largest) = overfull(&self.fills, self.buffer_limit) {
            self.flush(largest, work).await?;
        }
        Ok(())
    }

    #[allow(clippy::indexing_slicing, reason = "Partition numbers are below `PARTITIONS`.")]
    async fn flush(&mut self, index: usize, work: &(dyn KeyWork + Send)) -> Result<()> {
        let (held, rows) = (&mut self.pages[index], self.fills[index].rows);
        if rows == 0 { return Ok(()); }
        work.check_cancelled()?;
        let memory = work.memory();
        let batch = if held.len() == 1 && let Some(page) = held.pop() {
            page
        } else {
            let width = self.layout.schema.len();
            let scratch = rows * size_of::<(usize, usize)>()
                + held.len() * (size_of::<&ColumnBatch>() + size_of::<std::ops::Range<usize>>()) + width * size_of::<usize>();
            let _reservation = memory.reserve(scratch)?;
            let pages = held.iter().collect::<Vec<_>>();
            let spans: Vec<_> = pages.iter().map(|page| 0..page.len).collect();
            let picks = rtdb_columnar::picks::laid_out(&spans, rows);
            let fields: Vec<_> = (0..width).collect();
            let batch = gather_rows(&pages, &picks, &fields, GatherCustody::Compact, memory)?;
            held.clear();
            batch
        };
        self.fills[index] = Fill::empty();
        let at = self.writer.position()?;
        let estimate = self.layout.cost(&batch, memory)?;
        try_reserve(&mut self.manifest.partitions[index].offsets, 1)?;
        if rtdb_buggify::buggify!("query_operators::delay_partition_write") {
            rtdb_effects::yield_now().await;
        }
        self.writer.write_columns(batch, Arc::clone(&self.layout.schema), memory).await?;
        let inventory = &mut self.manifest.partitions[index];
        inventory.estimate = step::sum(inventory.estimate, estimate);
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
        if rtdb_buggify::buggify!("query_operators::delay_partition_replay") {
            rtdb_effects::yield_now().await;
        }
        let reader = match &mut self.reader {
            Some(reader) => reader,
            empty => empty.insert(self.spill.reader(&self.input.file, Arc::clone(&self.memory)).await?),
        };
        let width = self.input.width;
        let batch = reader.apply(move |reader| {
            reader.seek(&at)?;
            reader.read_columns(width)?.ok_or_else(|| super::invalid(super::errors::INVALID_SPILL, "Hash spill frame is absent"))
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
        let capacity = step::waiting_parts(PARTITIONS, (u32::BITS / HASH_RADIX_BITS) as usize);
        let reservation = memory.reserve(step::product(capacity, size_of::<(Split, [PartitionInput; INPUTS])>()))?;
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
            let estimate = inputs.iter().fold(0usize, |total, input| step::sum(total, input.inventory().estimate));
            let hashes = inputs.iter().fold(Hashes::none(), |seen, input| seen.beside(input.inventory().hashes));
            let Some(next) = split.again(estimate, self.limit, hashes) else {
                return Ok(Some(inputs.map(|input| input.open(&self.spill, work))));
            };
            let mut files = Vec::with_capacity(INPUTS);
            for (input, layout) in inputs.into_iter().zip(&self.layouts) {
                let mut writer = HashWriter::split_by(layout.clone(), next, &self.spill, work.memory()).await?;
                writer.extend(input.open(&self.spill, work), work).await?;
                files.push(writer.finish(work).await?);
            }
            let files: [PartitionFile; INPUTS] = files.try_into()
                .map_err(|_| super::broken("A partition round has not one file per input"))?;
            Self::push(&mut self.pending, next, &files);
        }
        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use super::super::aggregate::{AggregateWork, fixtures::{TestExecution, TestOptions}};
    use rtdb_plan::{ColumnId, Field};
    use rtdb_storage_encoding::{logical::{LogicalType, ScalarType}, value::Value};

    #[tokio::test]
    async fn whole_parts_keep_proportionate_arrow_pages_and_detach_oversized_slices() {
        use arrow_array::{ArrayRef, Int64Array};
        use rtdb_columnar::Column;

        let work = TestExecution::new(TestOptions::default(), 1 << 26);
        let logical = LogicalType::Scalar(ScalarType::I64);
        let schema = Arc::new(Schema::new(vec![Field {
            id: ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: logical.clone(),
        }]).unwrap());
        let spill = work.spill_access();
        let layout = HashLayout::set(schema, BatchShape::Native);
        let kept = FRAME_ROWS / 2;
        for rows in [kept, 8192] {
            let mut writer = HashWriter::new(layout.clone(), &spill, work.memory()).await.unwrap();
            let array: ArrayRef = Arc::new(Int64Array::from(vec![5; rows]));
            let field = Arc::new(rtdb_columnar::to_field("key", &logical).unwrap());
            let column = Column::Arrow { array: Arc::clone(&array), field, logical: Some(logical.clone()) };
            let page = ColumnBatch::settled(vec![column], rows, work.memory().reserve(1 << 17).unwrap()).unwrap();
            let window = page.slice(0, kept, work.memory()).unwrap();
            assert_eq!(window.filter_slice_fits(0..kept, work.memory()), rows == kept);
            let pressure = (rows == kept).then(|| {
                let memory = work.memory();
                memory.reserve(memory.limit_bytes() - memory.used_bytes() - (8 << 10)).unwrap()
            });
            writer.append(window, &work).await.unwrap();
            drop(pressure);
            let retained = writer.pages.iter().find_map(|pages| pages.first()).unwrap();
            let [Column::Arrow { array: stored, .. }] = retained.columns.as_slice() else { panic!("Expected an integer column") };
            assert_eq!(Arc::ptr_eq(&array, stored), rows == kept);
            assert_eq!(stored.len(), kept);
            if rows > kept { assert!(stored.get_buffer_memory_size() < array.get_buffer_memory_size()); }
            let file = writer.finish(&work).await.unwrap();
            let part = file.manifest.partitions.iter().position(|part| !part.offsets.is_empty()).unwrap();
            let mut replay = file.partition(part).open(&spill, &work);
            let read = replay.next_batch().await.unwrap().unwrap();
            assert_eq!(read.len, kept);
            assert_eq!(read.columns[0].value(kept - 1).unwrap(), Value::I64(5));
            assert!(replay.next_batch().await.unwrap().is_none());
        }
        work.context.spill_release().await;
    }

    #[tokio::test]
    async fn small_partition_writes_accumulate_to_full_frames_and_flush_the_tail() {
        let work = TestExecution::new(TestOptions::default(), 1 << 26);
        let schema = Arc::new(Schema::new(vec![Field {
            id: ColumnId(0), name: "key".into(), qualifier: None, qualified_only: false, unnamed: false,
            data_type: LogicalType::Scalar(ScalarType::I64),
        }]).unwrap());
        let spill = work.spill_access();
        let layout = HashLayout::set(schema, BatchShape::Native);
        assert_eq!(layout.row_cost, 192);
        let mut writer = HashWriter::new(layout, &spill, work.memory()).await.unwrap();
        for part in &writer.manifest.partitions {
            assert!(part.offsets.is_empty());
            assert_eq!(part.estimate, 0);
            assert_eq!(part.hashes, Hashes::none());
        }
        for _ in 0..17 {
            let batch = ColumnBatch::from_rows(&vec![vec![Value::I64(5)]; 64], work.memory()).unwrap();
            writer.append(batch, &work).await.unwrap();
        }
        let file = writer.finish(&work).await.unwrap();
        let index = file.manifest.partitions.iter().position(|inventory| !inventory.offsets.is_empty()).unwrap();
        let offsets = &file.manifest.partitions[index].offsets;
        assert_eq!(offsets.len(), 2);
        assert_eq!(offsets.allocator().credit().reserved_bytes(), offsets.capacity() * size_of::<SpillPosition>());
        assert_eq!(file.manifest._reservation.bytes(), size_of::<Manifest>());
        let mut replay = file.partition(index).open(&spill, &work);
        assert_eq!(replay.next_batch().await.unwrap().unwrap().len, FRAME_ROWS);
        assert_eq!(replay.next_batch().await.unwrap().unwrap().len, 64);
        assert!(replay.next_batch().await.unwrap().is_none());
    }
}
