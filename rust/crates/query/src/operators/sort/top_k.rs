//! Bounded `O(N log K)` Top-K selection for `ORDER BY ... LIMIT K [OFFSET O]`.
//!
//! Keeps at most `K = offset + fetch` rows of the incoming batches through
//! [`top_rows::offer`], in the order that [`super::flat_order`] reads from flat
//! key columns. Equal keys keep their arrival order.
//!
//! A row that does not precede the last kept row is refused in `O(1)` without
//! retaining its source batch. A batch is dropped when its last kept row leaves.
//! Source slots are bounded by K plus one incoming batch. Retained payload bytes
//! depend on batch size and compacted row width.

use std::cmp::Ordering;
use std::mem::size_of;
use std::sync::Arc;

use arrow_array::Array;
use rtdb_budget::memory::MemoryReservation;
use rtdb_columnar::{
    BatchWork, Column, ColumnBatch,
    gather::{GatherCustody, gather_rows},
};
use rtdb_storage_encoding::order::OrderBound;
use rtdb_storage_encoding::signed_word::signed_order;
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

use super::super::BatchShape;
use super::super::flat_keys::{KeyColumn, KeyView, SourceReaders};
use super::super::morsel::{MorselConfig, MorselOutcome, ScopedMorselWork, run_morsel_workers};
use super::super::sort::{SortPlan, sort_size_error};

use super::batches::{MemoryRun, Source, cutoff_precedes};
use super::flat_order::{SortColumn, SortKey, SortKind};
use super::top_rows::{self, Eviction, HeapItem, Offer};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod top_k_step;
use top_k_step::{self as step, BatchFate, Page};

/// A row that a worker keeps of the incoming batch. The slot of the batch and its first arrival are the same for all.
#[derive(Clone, Copy)]
struct IncomingItem {
    word: u64,
    row: u32,
    is_null: bool,
}

// Workers move these through their heaps.
const _: () = assert!(size_of::<IncomingItem>() == 16);

struct LocalWorkerHeap {
    items: Vec<IncomingItem>,
    _res: Arc<MemoryReservation>,
}

impl LocalWorkerHeap {
    fn reserve(charge: Option<Arc<MemoryReservation>>, limit: usize) -> MorselOutcome<Self> {
        match charge {
            None => MorselOutcome::Fallback,
            Some(reservation) => MorselOutcome::Done(Self {
                items: Vec::with_capacity(step::first_room(limit)),
                _res: reservation,
            }),
        }
    }
}

type TopColumn<'a> = KeyView<'a, SortColumn<'a>>;

impl<'a> TopColumn<'a> {
    #[inline]
    fn word(self, row: usize) -> Option<u64> {
        let (reader, offset) = self.at(row);
        reader.word(offset)
    }

    #[inline]
    fn bytes(self, row: usize) -> Option<&'a [u8]> {
        let (reader, offset) = self.at(row);
        reader.bytes(offset)
    }
    /// Choose the byte reader once per cutoff, including for very long runs
    /// of rejected contenders. Other physical layouts keep their row mapping.
    fn find_bytes(
        self, run: Option<(SortColumn<'_>, usize)>, rows: &mut std::ops::Range<usize>,
        work: &impl BatchWork, mut keep: impl FnMut(usize, Option<&[u8]>) -> bool,
    ) -> Result<Option<usize>> {
        match run {
            Some((SortColumn::Key(KeyColumn::Utf8(text)), first)) if text.nulls().is_none() => {
                find_row(rows, work, |row| keep(row, Some(text.value(first + row).as_bytes())))
            }
            Some((SortColumn::Key(KeyColumn::Binary(binary)), first)) if binary.nulls().is_none() => {
                find_row(rows, work, |row| keep(row, Some(binary.value(first + row))))
            }
            _ => find_row(rows, work, |row| keep(row, self.bytes(row))),
        }
    }
}

/// How the rows of the retained and the incoming batch compare.
#[derive(Clone, Copy)]
struct RowOrder<'a> {
    keys: &'a [SortKey],
    key_columns: &'a [usize],
    sources: &'a [Option<Source>],
    /// The slot and the key columns of a batch that is not in `sources` yet.
    incoming: Option<(u32, &'a [TopColumn<'a>])>,
}

impl RowOrder<'_> {
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "`try_new` refuses a plan without keys.")]
    fn compare(&self, left: HeapItem, right: HeapItem) -> Ordering {
        let leading = self.keys[0];
        let first = leading.words(left.word, right.word);
        step::compare_row(first, leading.is_word(), self.keys.len(), left.seq, right.seq, |at| {
            let (left, a) = self.column(left, at);
            let (right, b) = self.column(right, at);
            self.keys[at].cells(left, a, right, b)
        })
    }

    #[inline]
    #[allow(clippy::indexing_slicing, clippy::expect_used, reason = "A heap item names a live source, and `push_batch` and `compact` admit a source only when each of its key columns binds.")]
    fn column(&self, item: HeapItem, at: usize) -> (SortColumn<'_>, usize) {
        let row = item.row as usize;
        if let Some(columns) = step::incoming_columns(item.batch, self.incoming) { return columns[at].at(row); }
        let batch = &self.sources[item.batch as usize].as_ref().expect("live source").batch;
        let kind = self.keys[at].kind;
        // A retained page outlives its temporary readers. Rebind only the one source of this contender.
        match &batch.columns[self.key_columns[at]] {
            column @ Column::Arrow { .. } => (SortColumn::bind(column, batch.len, kind).expect("admitted Top-K source"), row),
            Column::Selected(column) => {
                let (source, offset) = column.cells.get(row).expect("admitted Top-K selection");
                let reader = SortColumn::bind_source(column.sources[source].as_ref(), kind).expect("admitted Top-K source");
                (reader, offset)
            }
        }
    }

    /// Borrow the cutoff only until the first contender. Its page may
    /// be released on replacement. Bind the second column on the first
    /// leading tie and reuse it for the rest of the rejected rows.
    #[inline]
    #[allow(clippy::indexing_slicing, reason = "The incoming batch binds every key, and its columns cover every offered row.")]
    fn next_contender(
        &self, rows: &mut std::ops::Range<usize>, cutoff: Option<HeapItem>,
        columns: &[TopColumn<'_>], run: Option<(SortColumn<'_>, usize)>, work: &impl BatchWork,
    ) -> Result<Option<usize>> {
        let Some(last) = cutoff else {
            let row = rows.next();
            if let Some(row) = row { work.check_cancelled_at(row)?; }
            return Ok(row);
        };
        let key = self.keys[0];
        let leading = columns[0];
        let mut secondary = None;
        let mut contender = |first: Ordering, row| {
            if first.is_eq() && self.keys.len() > 1 {
                let (bound, at) = *secondary.get_or_insert_with(|| self.column(last, 1));
                let (candidate, offset) = columns[1].at(row);
                let second = self.keys[1].cells(bound, at, candidate, offset);
                step::serial_contender(second, self.keys.len() - 1)
            } else {
                step::serial_contender(first, self.keys.len())
            }
        };
        if let Some((SortColumn::Key(KeyColumn::I64(values, None)), first)) = run {
            let values = &values[first..];
            find_row(rows, work, |row| contender(key.words(last.word, Some(signed_order(values[row]))), row))
        } else if key.is_word() {
            find_row(rows, work, |row| contender(key.words(last.word, leading.word(row)), row))
        } else {
            let (reader, offset) = self.column(last, 0);
            let bytes = reader.bytes(offset);
            leading.find_bytes(run, rows, work, |row, value| contender(key.compare_bytes(bytes, value), row))
        }
    }

    /// Offers a row to the first `limit` rows in `kept`. `whole` gives what an item leaves out.
    #[inline]
    fn offer<T: Copy>(&self, kept: &mut Vec<T>, limit: usize, item: T, whole: impl Fn(T) -> HeapItem + Copy) -> Offer<T> {
        if step::reserve_selection(kept.len(), kept.capacity(), limit) {
            let target = top_rows::selection_capacity(kept.len(), limit);
            kept.reserve_exact(target - kept.len());
        }
        top_rows::offer(kept, limit, item, whole, |left, right| self.compare(left, right) == Ordering::Greater)
    }
}

#[inline]
fn find_row(
    rows: &mut std::ops::Range<usize>, work: &impl BatchWork, mut keep: impl FnMut(usize) -> bool,
) -> Result<Option<usize>> {
    for row in rows {
        work.check_cancelled_at(row)?;
        if keep(row) { return Ok(Some(row)); }
    }
    Ok(None)
}

/// A page ordered against the query can otherwise replace the heap on
/// nearly every row. If its final K rows all precede every earlier row
/// on the leading key alone, none of those earlier rows can survive.
/// A tie across the boundary leaves the page intact.
fn dominated_prefix(
    len: usize, limit: usize, key: SortKey, leading: TopColumn<'_>, work: &impl BatchWork,
) -> Result<usize> {
    let Some(split) = step::suffix_pivot(len, limit) else { return Ok(0); };
    let (pivot, at) = leading.at(split);
    let violation = find_row(&mut (0..len), work, |row| {
        let (column, offset) = leading.at(row);
        step::violates_suffix(row, split, key.cells(column, offset, pivot, at).is_gt())
    })?;
    Ok(step::pruned_rows(split, violation))
}

fn absent_source() -> rtdb_value::error::Anomaly { super::super::broken("A Top-K row has no source page") }

pub(super) struct TopKHeap {
    limit: usize,
    keys: Vec<SortKey>,
    key_columns: Vec<usize>,
    sources: Vec<Option<Source>>,
    free_slots: Vec<u32>,
    source_rows: usize,
    live_sources: usize,
    retained_bytes: usize,
    heap: Vec<HeapItem>,
    next_seq: u64,
    reservation: Arc<MemoryReservation>,
}

impl TopKHeap {
    /// Returns `Ok(Some(heap))` when every sort key's declared type qualifies for
    /// fast primitive Top-K execution, or `Ok(None)` to use the general block sort.
    pub(super) fn try_new(
        limit: usize,
        key_types: &[LogicalType],
        plan: &SortPlan,
        key_columns: &[usize],
    ) -> Result<Option<Self>> {
        if !top_rows::heap_layout(limit, key_types.len(), plan.order.len(), key_columns.len()) {
            return Ok(None);
        }
        let heap_bytes = top_rows::heap_bytes(
            limit, size_of::<HeapItem>(), plan.order.len(),
            size_of::<SortKey>() + size_of::<usize>() + size_of::<TopColumn<'_>>(),
        ).ok_or_else(sort_size_error)?;
        let Some(reservation) = plan.work.memory().try_reserve(heap_bytes) else {
            return Ok(None);
        };
        let mut keys = Vec::with_capacity(plan.order.len());
        for (ty, expr) in key_types.iter().zip(&plan.order) {
            let Some(kind) = SortKind::of(ty) else { return Ok(None) };
            keys.push(SortKey { kind, descending: expr.descending, nulls_first: expr.nulls_first });
        }
        Ok(Some(Self {
            limit,
            keys,
            key_columns: key_columns.to_vec(),
            sources: Vec::new(),
            free_slots: Vec::new(),
            source_rows: 0,
            live_sources: 0,
            retained_bytes: 0,
            heap: Vec::with_capacity(step::first_room(limit)),
            next_seq: 0,
            reservation,
        }))
    }

    pub(super) fn len(&self) -> usize {
        self.heap.len()
    }

    fn bind_keys<'a, 'b: 'a>(
        &self, batch: &'b ColumnBatch, sources: &'a mut SourceReaders<SortColumn<'b>>,
        columns: &mut [KeyView<'a, SortColumn<'b>>], work: &impl BatchWork,
    ) -> Result<bool> {
        sources.bind(batch, &self.key_columns, columns, work,
            |i, column| SortColumn::bind(column, batch.len, self.keys.get(i)?.kind),
            |i, source| SortColumn::bind_source(source, self.keys.get(i)?.kind),
        )
    }

    /// Processes an incoming `batch`. Returns `Ok(None)` if handled by the Top-K
    /// heap, or `Ok(Some(batch))` if `batch` has an incompatible layout and the
    /// caller should fall back to `Block`.
    pub(super) fn push_batch(
        &mut self,
        batch: ColumnBatch,
        plan: &SortPlan,
        config: MorselConfig,
    ) -> Result<Option<ColumnBatch>> {
        match step::page(batch.len) {
            Page::Empty => return Ok(None),
            Page::Fallback => return Ok(Some(batch)),
            Page::Select => {}
        }
        let context = plan.work.as_ref();
        let empty = SortColumn::Key(KeyColumn::Nulls);
        let Some(mut sources) = SourceReaders::for_keys(&batch, &self.key_columns, empty, context.memory()) else {
            return Ok(Some(batch));
        };
        let mut inline = [TopColumn::Direct(empty); 2];
        let mut wide = Vec::new();
        let columns = match inline.get_mut(..self.keys.len()) {
            Some(columns) => columns,
            None => {
                wide = vec![TopColumn::Direct(empty); self.keys.len()];
                &mut wide[..]
            }
        };
        if !self.bind_keys(&batch, &mut sources, columns, &plan.work)? { return Ok(Some(batch)); }
        let columns: &[TopColumn<'_>] = &*columns;
        let leading = *columns.first().ok_or_else(absent_source)?;

        // Choose a slot before any eviction. Slots released during this pass may
        // be reused by the next batch, never by comparisons against this one.
        let incoming = step::incoming_slot(self.free_slots.pop(), self.sources.len()).ok_or_else(sort_size_error)?;
        let mut accepted_from_batch = 0usize;
        let base_seq = self.next_seq;
        let next_seq = step::next_arrival(base_seq, batch.len as u64).ok_or_else(sort_size_error)?;
        let item = |row: usize| HeapItem {
            batch: incoming, row: row as u32, seq: step::occurrence(base_seq, row as u32), word: leading.word(row),
        };
        let whole = |item: IncomingItem| HeapItem {
            batch: incoming, row: item.row, seq: step::occurrence(base_seq, item.row),
            word: step::unpack_word(item.word, item.is_null),
        };

        let key = self.keys.first().copied().ok_or_else(absent_source)?;
        let start = dominated_prefix(batch.len, self.limit, key, leading, &plan.work)?;
        let worker_heaps = if start == 0 {
            self.worker_heaps(plan, config, batch.len, (incoming, columns), item, whole)?
        } else {
            // The narrowed input is only K rows, too small for multiple worker heaps.
            None
        };
        // Worker and heap iteration order are unrelated to SQL arrival. Keep the
        // reservations with their items and compare the original occurrence last.
        let mut survivors = worker_heaps.iter().flatten().flat_map(|heap| heap.items.iter().copied().map(whole)).enumerate();
        let mut rows = start..step::serial_rows(worker_heaps.is_some(), batch.len);
        // Finding a contiguous run of selected rows can scan all the picks.
        // Do it once for the page, never once per cutoff.
        let run = leading.run();
        loop {
            let order = RowOrder {
                keys: &self.keys, key_columns: &self.key_columns, sources: &self.sources, incoming: Some((incoming, columns)),
            };
            let candidate = if let Some((index, survivor)) = survivors.next() {
                context.check_cancelled_at(index)?;
                survivor
            } else {
                if rows.is_empty() { break; }
                let last = step::cutoff_step(self.heap.first().copied(), self.heap.len(), self.limit);
                let Some(row) = order.next_contender(&mut rows, last, columns, run, &plan.work)? else { break };
                item(row)
            };
            let offer = order.offer(&mut self.heap, self.limit, candidate, |item| item);
            accepted_from_batch = self.apply_offer(accepted_from_batch, incoming, offer, plan)?;
        }
        drop(worker_heaps);
        drop(wide);
        drop(sources);
        self.next_seq = next_seq;

        self.retain_source(plan, batch, incoming, accepted_from_batch)?;
        Ok(None)
    }

    fn apply_offer(&mut self, held: usize, incoming: u32, offer: Offer<HeapItem>, plan: &SortPlan) -> Result<usize> {
        let (survivors, evicted) = top_rows::account_offer(held, incoming, offer).ok_or_else(sort_size_error)?;
        if let Some(page) = evicted { self.decrement_source(page as usize, plan)?; }
        Ok(survivors)
    }

    fn worker_heaps(
        &self, plan: &SortPlan, config: MorselConfig, rows: usize, incoming: (u32, &[TopColumn<'_>]),
        item: impl Fn(usize) -> HeapItem + Sync, whole: impl Fn(IncomingItem) -> HeapItem + Copy + Sync,
    ) -> Result<Option<Vec<LocalWorkerHeap>>> {
        let limit = self.limit;
        if !top_rows::parallel_selection(config.effective_threads(rows), limit, rows) {
            return Ok(None);
        }
        let context = plan.work.as_ref();
        let order = RowOrder {
            keys: &self.keys, key_columns: &self.key_columns, sources: &self.sources, incoming: Some(incoming),
        };
        let cutoff = step::cutoff_step(self.heap.first().copied(), self.heap.len(), limit);
        let ranges = config.balanced_morsel_ranges(rows, 2, 1);
        let memory = context.memory();
        let local_bytes = step::charge_array(64, limit, size_of::<IncomingItem>());

        let outcome = run_morsel_workers(
            context.workers(), config,
            &ranges,
            || context.check_cancelled(),
            |_| Ok(LocalWorkerHeap::reserve(memory.try_reserve(local_bytes), limit)),
            |state, _, range, aborted| -> Result<MorselOutcome<()>> {
                let work = ScopedMorselWork::new(context, aborted);
                for row in range.start..range.end {
                    work.check_cancelled_at(row)?;
                    let item = item(row);
                    if !step::worker_keeps(cutoff.map(|last| order.compare(last, item))) { continue; }
                    let (word, is_null) = step::pack_word(item.word);
                    let item = IncomingItem { word, row: item.row, is_null };
                    order.offer(&mut state.items, limit, item, whole);
                }
                Ok(MorselOutcome::Done(()))
            },
        )?;

        Ok(match outcome {
            MorselOutcome::Done(heaps) => Some(heaps),
            MorselOutcome::Fallback => None,
        })
    }

    fn retain_source(
        &mut self, plan: &SortPlan, batch: ColumnBatch, incoming: u32, accepted_from_batch: usize,
    ) -> Result<()> {
        let context = plan.work.as_ref();
        match step::batch_fate(accepted_from_batch, incoming as usize, self.sources.len()) {
            BatchFate::Discard => return Ok(()),
            BatchFate::Recycle => {
                self.free_slots.push(incoming);
                return Ok(());
            }
            BatchFate::Retain => {}
        }
        let batch_bytes = batch.working_set_bytes(context.memory())?;
        let batch_rows = batch.len;
        let source = Some(Source { batch, remaining: accepted_from_batch });
        if let Some(slot) = self.sources.get_mut(incoming as usize) {
            *slot = source;
        } else {
            self.reserve_source_slot()?;
            self.sources.push(source);
        }
        (self.live_sources, self.source_rows, self.retained_bytes) = step::retained(
            self.live_sources, self.source_rows, self.retained_bytes, batch_rows, batch_bytes,
        );
        // Compact if retained batches hold far more rows/bytes than `limit`.
        let mem_limit = context.options().memory_bytes;
        if top_rows::needs_compaction(self.retained_bytes, mem_limit, self.live_sources, self.source_rows, self.limit)
        {
            self.compact(plan)?;
        }
        Ok(())
    }

    fn decrement_source(&mut self, idx: usize, plan: &SortPlan) -> Result<()> {
        let slot = self.sources.get_mut(idx).ok_or_else(absent_source)?;
        let src = slot.as_mut().ok_or_else(absent_source)?;
        match top_rows::evict(src.remaining) {
            Eviction::Vacant => return Err(absent_source()),
            Eviction::Keep(count) => src.remaining = count,
            Eviction::Release => {
                let rows = src.batch.len;
                let bytes = src.batch.working_set_bytes(plan.work.memory())?;
                self.retained_bytes = step::released(self.retained_bytes, bytes);
                *slot = None;
                self.free_slots.push(idx as u32);
                self.live_sources = step::released(self.live_sources, 1);
                self.source_rows = step::released(self.source_rows, rows);
            }
        }
        Ok(())
    }

    // Reserve room for each source and its eventual vacant slot together.
    fn reserve_source_slot(&mut self) -> Result<()> {
        let capacity = self.sources.capacity();
        if self.sources.len() == capacity {
            let target = step::source_room(capacity, self.limit).ok_or_else(sort_size_error)?;
            let (slots, spares, growth) = step::source_growth(
                capacity, self.free_slots.len(), target, size_of::<Option<Source>>() + size_of::<u32>(),
            ).ok_or_else(sort_size_error)?;
            let lease = super::super::sole(&mut self.reservation)?;
            lease.extend(growth)?;
            self.sources.reserve_exact(slots);
            self.free_slots.reserve_exact(spares);
        }
        Ok(())
    }

    /// Compacts all `<= limit` surviving rows in the heap into a single compact
    /// `ColumnBatch`, releasing all old bulky source batches.
    fn compact(&mut self, plan: &SortPlan) -> Result<()> {
        if !step::may_compact(self.heap.len(), self.live_sources) {
            return Ok(());
        }
        let memory = plan.work.memory();
        let compacted = self.gather_survivors(plan)?;
        // A gathered page whose keys no longer bind cannot be compared, so the old pages stay.
        let binds = self.key_columns.iter().zip(&self.keys).all(|(&column, key)| compacted.columns.get(column)
            .is_some_and(|column| SortColumn::bind(column, compacted.len, key.kind).is_some()));
        if !binds { return Ok(()); }
        let compacted_bytes = compacted.working_set_bytes(memory)?;
        let compacted_len = compacted.len;
        if !top_rows::compact_positions(&mut self.heap) { return Err(sort_size_error()); }
        self.sources.clear();
        self.free_slots.clear();
        self.sources.push(Some(Source { batch: compacted, remaining: self.heap.len() }));
        self.live_sources = 1;
        self.source_rows = compacted_len;
        self.retained_bytes = compacted_bytes;
        Ok(())
    }

    /// Tests whether the `limit`-th (worst) row currently in the heap strictly
    /// precedes `bound`, allowing the sort to stop consuming `input` early.
    pub(super) fn cutoff_precedes(
        &self,
        plan: &SortPlan,
        shape: BatchShape,
        bound: &OrderBound,
    ) -> Result<bool> {
        cutoff_precedes(plan, &self.key_columns, shape, self.limit, self.heap.len(), bound, |_| {
            let cutoff = self.heap.first()?;
            let source = self.sources.get(cutoff.batch as usize)?.as_ref()?;
            Some((&source.batch, cutoff.row as usize))
        })
    }

    /// Flushes all surviving rows into a single compact `ColumnBatch` (in arrival
    /// order) for seamless fallback to the general `Block` path if a heterogeneous
    /// batch arrives mid-stream.
    pub(super) fn into_fallback_batch(mut self, plan: &SortPlan) -> Result<Option<ColumnBatch>> {
        if self.heap.is_empty() {
            return Ok(None);
        }
        // Preserve original arrival order so fallback stable sort keeps exact tie-breaking!
        self.heap.sort_unstable_by_key(|item| item.seq);
        self.gather_survivors(plan).map(Some)
    }

    fn gather_survivors(&self, plan: &SortPlan) -> Result<ColumnBatch> {
        let memory = plan.work.memory();
        let width = plan.schema.len();
        let scratch = step::gather_charge(
            width, self.sources.len(), self.live_sources, self.heap.len(),
            size_of::<usize>(), size_of::<&ColumnBatch>(), size_of::<(usize, usize)>(),
        );
        let _charge = memory.reserve(scratch)?;
        let all_cols: Vec<usize> = (0..width).collect();
        let mut slot_map = vec![usize::MAX; self.sources.len()];
        let mut live_batches = Vec::with_capacity(self.live_sources);
        let mut rows = Vec::with_capacity(self.heap.len());
        for item in &self.heap {
            let src_idx = item.batch as usize;
            let (Some(mapped), Some(Some(source))) = (slot_map.get_mut(src_idx), self.sources.get(src_idx)) else {
                return Err(absent_source());
            };
            let (position, append) = step::gather_slot(*mapped, live_batches.len());
            if append {
                *mapped = position;
                live_batches.push(&source.batch);
            }
            rows.push((position, item.row as usize));
        }
        gather_rows(&live_batches, &rows, &all_cols, GatherCustody::Compact, memory)
    }

    /// Sorts the surviving `<= limit` rows, skips `offset` rows immediately without
    /// materializing them, and returns a [`MemoryRun`] ready to emit only the
    /// final surviving rows via `gather`.
    pub(super) fn finish(mut self, offset: usize, plan: &SortPlan) -> Result<MemoryRun> {
        let context = plan.work.as_ref();
        context.check_cancelled()?;
        // Sort surviving <= K items into final ascending order (`O(K log K)`).
        let mut items = std::mem::take(&mut self.heap);
        let order = RowOrder { keys: &self.keys, key_columns: &self.key_columns, sources: &self.sources, incoming: None };
        items.sort_unstable_by(|&left, &right| order.compare(left, right));

        let skip = step::skipped(offset, items.len());
        let (evicted, kept) = items.split_at(skip);
        for evicted in evicted {
            self.decrement_source(evicted.batch as usize, plan)?;
        }
        let mut output = context.memory().reserve(step::charge_array(
            0, kept.len(), size_of::<(usize, usize)>() + size_of::<usize>(),
        ))?;
        let positions: Vec<(usize, usize)> = kept
            .iter()
            .map(|item| (item.batch as usize, item.row as usize))
            .collect();
        let order: Vec<usize> = (0..positions.len()).collect();

        drop(items);
        drop(self.free_slots);
        drop(self.keys);
        drop(self.key_columns);
        let charge = step::remaining_charge(self.sources.capacity(), size_of::<Option<Source>>());
        let lease = super::super::sole(&mut self.reservation)?;
        lease.settle_to(charge)?;
        lease.absorb(super::super::sole(&mut output)?)?;
        Ok(MemoryRun {
            single_identity: false,
            batches: self.sources,
            positions,
            order: order.into_iter(),
            _scratch: self.reservation,
        })
    }
}
