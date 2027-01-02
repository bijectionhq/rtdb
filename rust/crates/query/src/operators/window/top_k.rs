#[path = "top_k_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod top_k_step;

use super::super::{BatchInput, BatchShape};
use rtdb_columnar::gather::{GatherCustody, gather_rows};
use std::{
    cmp::Ordering,
    collections::{BinaryHeap, VecDeque},
    mem::size_of,
    sync::Arc,
};

use async_trait::async_trait;
use std::{future::Future, pin::Pin};
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Schema, WindowExpr, WindowNumericOrder, WindowNumericOrderColumn, WindowRowNumberLimit};
use rtdb_value::error::Result;

use super::{WindowPartitions, window_size, window_step};
use super::super::keys::KeyWork;
use super::super::{invalid, sort::SortOptions};
use rtdb_scalar::window_target;
use top_k_step::Inventory;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, ordinal_column_by, poll_nested_batch};
use super::super::{ScalarColumn, ScalarKey};

pub struct RowNumberLimit {
    count: usize,
    order: WindowNumericOrder,
}

impl RowNumberLimit {
    /// Applies runtime memory and top-k threshold options to a planner-decided [`WindowRowNumberLimit`].
    pub fn from_plan(plan: &WindowRowNumberLimit, options: SortOptions) -> Option<Self> {
        if !window_step::admits_heap(plan.count, options.top_k_rows, options.memory_bytes) {
            return None;
        }
        Some(Self {
            count: plan.count,
            order: plan.order,
        })
    }
}

type NumericKey = (bool, u64);

enum FastNumericColumn<'a> {
    I64(&'a [i64]),
    F64(&'a [f64]),
    General(Option<ScalarColumn<'a>>),
}

fn bind_numeric_batch<'a>(order: WindowNumericOrderColumn, batch: &'a ColumnBatch) -> Option<NumericKeyReader<'a>> {
    let column = batch.columns.get(order.position)?;
    let desc_mask = if order.descending { u64::MAX } else { 0 };
    let fast = match column {
        Column::Arrow { array, field, logical } => {
            let inferred = logical.is_none().then(|| rtdb_columnar::from_field(field).ok()).flatten();
            let effective = logical.as_ref().or(inferred.as_ref());
            let direct = if array.null_count() == 0 && array.len() >= batch.len {
                if !order.float
                    && matches!(
                        effective,
                        Some(rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64))
                    )
                    && let Some(ints) = array.as_any().downcast_ref::<arrow_array::Int64Array>()
                {
                    Some(FastNumericColumn::I64(ints.values().as_ref()))
                } else if order.float
                    && matches!(
                        effective,
                        Some(rtdb_storage_encoding::logical::LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::F64))
                    )
                    && let Some(floats) = array.as_any().downcast_ref::<arrow_array::Float64Array>()
                {
                    Some(FastNumericColumn::F64(floats.values().as_ref()))
                } else {
                    None
                }
            } else {
                None
            };
            direct.unwrap_or_else(|| FastNumericColumn::General(ScalarColumn::bind(array.as_ref(), field, effective)))
        }
        _ => FastNumericColumn::General(None),
    };
    Some(NumericKeyReader { order, column, fast, desc_mask })
}

#[inline(always)]
fn encode_numeric_key(order: WindowNumericOrderColumn, value: ScalarKey<'_>) -> Option<NumericKey> {
    let word = match value {
        ScalarKey::Null => None,
        ScalarKey::Signed(value) if top_k_step::numeric_kind(order.float, false) => Some(rtdb_storage_encoding::signed_word::signed_order(value)),
        ScalarKey::Float(value) if top_k_step::numeric_kind(order.float, true) => {
            let normalized = rtdb_storage_encoding::order::TotalF64::new(value);
            Some(rtdb_value::float_order::f64_key(normalized.get()))
        }
        _ => return None,
    };
    Some(window_step::numeric_rank(word, order.nulls_first, order.descending))
}

struct NumericKeyReader<'a> {
    order: WindowNumericOrderColumn,
    column: &'a Column,
    fast: FastNumericColumn<'a>,
    desc_mask: u64,
}

impl NumericKeyReader<'_> {
    #[inline(always)]
    fn is_direct(&self) -> bool {
        matches!(self.fast, FastNumericColumn::I64(_) | FastNumericColumn::F64(_))
    }

    #[inline(always)]
    #[allow(clippy::indexing_slicing, reason = "Direct slices are bound only when `array.len() >= batch.len`.")]
    fn key(&self, row: usize) -> Option<NumericKey> {
        match self.fast {
            FastNumericColumn::I64(values) => {
                let word = rtdb_storage_encoding::signed_word::signed_order(values[row]) ^ self.desc_mask;
                Some((self.order.nulls_first, word))
            }
            FastNumericColumn::F64(values) => {
                let normalized = rtdb_storage_encoding::order::TotalF64::new(values[row]);
                let word = rtdb_value::float_order::f64_key(normalized.get()) ^ self.desc_mask;
                Some((self.order.nulls_first, word))
            }
            FastNumericColumn::General(flat) => {
                let value = match flat {
                    Some(flat) => flat.read(row),
                    None => self.column.arrow_cell(row).and_then(ScalarKey::read)?,
                };
                encode_numeric_key(self.order, value)
            }
        }
    }
}

#[inline(always)]
fn row_key<const N: usize>(readers: &[Option<NumericKeyReader<'_>>; N], row: usize) -> Option<[NumericKey; N]> {
    let mut keys = [(false, 0); N];
    for (key, reader) in keys.iter_mut().zip(readers) {
        *key = reader.as_ref()?.key(row)?;
    }
    Some(keys)
}

type ReopenWindow = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = Result<BoxBatchCursor>> + Send>> + Send>;

enum State {
    Pending { input: BoxBatchCursor, partitions: WindowPartitions, reopen: ReopenWindow },
    Selected { batches: VecDeque<ColumnBatch>, _inventory: Arc<MemoryReservation> },
    Ordinary(BoxBatchCursor),
    Finished,
}

pub struct TopKWindow {
    state: State,
    limit: RowNumberLimit,
    positions: Vec<usize>,
    rank_name: String,
    shape: BatchShape,
    context: Arc<dyn KeyWork + Send>,
    options: SortOptions,
    observation: Arc<dyn super::super::trace::OperatorObservation>,
}

impl TopKWindow {
    pub fn new(input: BatchInput, schema: &Schema, partition_by: &[rtdb_plan::ColumnId], rank: &WindowExpr,
        context: Arc<dyn KeyWork + Send>, options: SortOptions, limit: RowNumberLimit, reopen: ReopenWindow,
    ) -> Result<Self> {
        let partitions = WindowPartitions::new(schema, partition_by, context.as_ref())?;
        let BatchInput { batches: input, shape } = input;
        Ok(Self { state: State::Pending { input, partitions, reopen }, limit, positions: (0..schema.len()).collect(),
            rank_name: rank.field.name.clone(), shape, context, options,
            observation: super::super::trace::discarding_operator_observation() })
    }

    pub fn observing(mut self, observation: Arc<dyn super::super::trace::OperatorObservation>) -> Self {
        self.observation = observation;
        self
    }

    async fn start_selection(
        &mut self, input: BoxBatchCursor, partitions: WindowPartitions, reopen: ReopenWindow,
    ) -> Result<State> {
        let selected = match self.limit.order {
            WindowNumericOrder::Single(order) => self.select(input, partitions, order).await,
            WindowNumericOrder::Pair(order) => self.select(input, partitions, order).await,
        };
        let outcome = selected.map_err(|error| (error.is_memory_exhausted(), error));
        Ok(match top_k_step::selection(outcome)? {
            Some(output) => {
                self.observation.set_value(super::super::trace::OperatorCounter::InputOrderReused, 0);
                self.observation.set_value(super::super::trace::OperatorCounter::RowNumberLimit, self.limit.count as u64);
                output
            }
            None => State::Ordinary(reopen().await?),
        })
    }

    async fn select<const N: usize>(
        &mut self, mut input: BoxBatchCursor, mut partitions: WindowPartitions, order: [WindowNumericOrderColumn; N],
    ) -> Result<Option<State>> {
        let context = self.context.as_ref();
        let mut groups: Vec<BinaryHeap<Candidate<N>>> = Vec::new();
        let mut inventory = context.memory().reserve(256)?;
        let mut seen = 0usize;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            batch.validate_readable(context)?;
            partitions.validate()?;
            if !top_k_step::nonempty(batch.len) { continue; }
            let next = window_step::rows_after(seen, batch.len)
                .ok_or_else(|| invalid(super::super::errors::WINDOW_COUNT, "Window row number overflow"))?;
            let batch = Arc::new(batch);
            let readers = order.map(|column| bind_numeric_batch(column, &batch));
            let all_direct = N > 1 && readers.iter().all(|r| r.as_ref().is_some_and(NumericKeyReader::is_direct));
            let mut progress = Some(next);
            partitions.identify(&batch, self.shape, &self.context, |row, group, first| {
                if all_direct && !first && progress.is_some()
                    && let Some(heap) = groups.get(group)
                    && !top_k_step::has_room(heap.len(), self.limit.count)
                    && let Some(worst) = heap.peek()
                    && let Some(first_reader) = readers.first().and_then(Option::as_ref)
                    && let Some(first_key) = first_reader.key(row)
                    && first_key > worst.order.0[0]
                {
                    return Ok(());
                }
                let Some(order) = top_k_step::candidate_order(&mut progress, seen, row, || row_key(&readers, row)) else {
                    return Ok(());
                };
                let heap = self.partition_heap(&mut groups, &mut inventory, group, first)?;
                self.retain_candidate(heap, &mut inventory, order, &batch, row)
            })?;
            let Some(end) = progress else { return Ok(None); };
            seen = end;
            rtdb_effects::consume_budget().await;
        }
        drop((input, partitions));

        self.output_pages(groups).await.map(Some)
    }

    fn partition_heap<'a, const N: usize>(
        &self, groups: &'a mut Vec<BinaryHeap<Candidate<N>>>, inventory: &mut Arc<MemoryReservation>,
        group: usize, first: bool,
    ) -> Result<&'a mut BinaryHeap<Candidate<N>>> {
        if first {
            debug_assert_eq!(group, groups.len());
            let bytes = top_k_step::double_charge(size_of::<BinaryHeap<Candidate<N>>>());
            admit(inventory, bytes, self.options.memory_bytes)?;
            groups.push(BinaryHeap::new());
        }
        groups.get_mut(group).ok_or_else(|| super::super::broken("A window row has no partition"))
    }

    fn retain_candidate<const N: usize>(
        &self, heap: &mut BinaryHeap<Candidate<N>>, inventory: &mut Arc<MemoryReservation>,
        order: ([NumericKey; N], usize), batch: &Arc<ColumnBatch>, row: usize,
    ) -> Result<()> {
        let room = top_k_step::has_room(heap.len(), self.limit.count);
        let better = !room && heap.peek().is_some_and(|worst| {
            let keys = order.0.cmp(&worst.order.0);
            window_target::compare_candidate(keys.into(), order.1, worst.order.1) == rtdb_scalar::truth::Order::Less
        });
        if !window_target::takes_candidate(heap.len(), self.limit.count, better) {
            return Ok(());
        }
        if room {
            if top_k_step::needs_growth(heap.len(), heap.capacity()) {
                let additional = window_step::heap_growth(heap.len(), self.limit.count);
                let candidate_bytes = size_of::<Candidate<N>>() + size_of::<ColumnBatch>() + 2 * size_of::<usize>();
                admit(inventory, window_step::storage(additional, candidate_bytes, 0).ok_or_else(window_size)?, self.options.memory_bytes)?;
                heap.reserve_exact(additional);
            }
            heap.push(Candidate { order, batch: Arc::clone(batch), row });
        } else {
            let mut worst = heap.peek_mut().ok_or_else(|| super::super::broken("A full window heap has no cutoff row"))?;
            *worst = Candidate { order, batch: Arc::clone(batch), row };
        }
        Ok(())
    }

    async fn output_pages<const N: usize>(&mut self, groups: Vec<BinaryHeap<Candidate<N>>>) -> Result<State> {
        let context = self.context.as_ref();
        let page_rows = self.options.batch_rows;
        let selected = groups.iter().map(BinaryHeap::len).sum::<usize>();
        let mut rows = groups.into_iter().flat_map(|heap| heap.into_sorted_vec().into_iter().enumerate());
        let capacity = window_step::page_capacity(selected, page_rows);
        let row_bytes = size_of::<(usize, Candidate<N>)>()
            + size_of::<&ColumnBatch>()
            + size_of::<(usize, usize)>();
        let _scratch = context.memory().reserve(window_step::storage(capacity, row_bytes, 0).ok_or_else(window_size)?)?;
        let mut page = Vec::with_capacity(capacity);
        let mut output = VecDeque::new();
        let mut output_inventory = context.memory().reserve(256)?;
        loop {
            context.check_cancelled()?;
            page.extend(rows.by_ref().take(page_rows));
            if !top_k_step::nonempty(page.len()) { break; }
            let sources = page.iter().map(|(_, candidate)| candidate.batch.as_ref()).collect::<Vec<_>>();
            let picks = page.iter().enumerate().map(|(index, (_, candidate))| (index, candidate.row)).collect::<Vec<_>>();
            let mut batch = gather_rows(&sources, &picks, &self.positions, GatherCustody::Compact, context.memory())?;
            #[allow(clippy::indexing_slicing, reason = "`ordinal_column_by` asks only for rows below `page.len()`.")]
            let ordinal = |row: usize| top_k_step::ordinal(page[row].0);
            let (rank, reservation) = ordinal_column_by(page.len(), &self.rank_name, context, ordinal)?;
            batch.append_column(rank, reservation, context.memory())?;
            admit(&mut output_inventory, top_k_step::double_charge(size_of::<ColumnBatch>()), self.options.memory_bytes)?;
            output.push_back(batch);
            page.clear();
            rtdb_effects::consume_budget().await;
        }
        Ok(State::Selected { batches: output, _inventory: output_inventory })
    }
}

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize, memory_bytes: usize) -> Result<()> {
    match top_k_step::inventory(reservation.bytes(), bytes, memory_bytes) {
        Inventory::Cover(total) => super::super::sole(reservation)?.cover(total),
        Inventory::OverBudget => Err(invalid(super::super::errors::WINDOW_TOP_K_SIZE, "Window top-k exceeds the sort memory limit")),
        Inventory::Overflow => Err(window_size()),
    }
}

struct Candidate<const N: usize> {
    order: ([NumericKey; N], usize),
    batch: Arc<ColumnBatch>,
    row: usize,
}

impl<const N: usize> PartialEq for Candidate<N> {
    fn eq(&self, other: &Self) -> bool { self.order == other.order }
}

impl<const N: usize> Eq for Candidate<N> {}

impl<const N: usize> PartialOrd for Candidate<N> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> { Some(self.cmp(other)) }
}

impl<const N: usize> Ord for Candidate<N> {
    fn cmp(&self, other: &Self) -> Ordering {
        let keys = self.order.0.cmp(&other.order.0);
        window_target::compare_candidate(keys.into(), self.order.1, other.order.1).into()
    }
}

#[async_trait]
impl BatchCursor for TopKWindow {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.context.check_cancelled()?;
        let state = std::mem::replace(&mut self.state, State::Finished);
        if let State::Pending { input, partitions, reopen } = state {
            self.state = self.start_selection(input, partitions, reopen).await?;
        } else {
            self.state = state;
        }
        match &mut self.state {
            State::Selected { batches, .. } => Ok(batches.pop_front()),
            State::Ordinary(window) => poll_nested_batch(window.as_mut()).await,
            State::Finished => Ok(None),
            State::Pending { .. } => Err(super::super::broken("A window selection did not run")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn numeric_window_order_preserves_null_policy_and_normalizes_float_ties() {
        for descending in [false, true] {
            for nulls_first in [false, true] {
                let order = WindowNumericOrderColumn { position: 0, float: true, descending, nulls_first };
                let rank = |key| encode_numeric_key(order, key).unwrap();
                assert_eq!(rank(ScalarKey::Null) < rank(ScalarKey::Float(0.0)), nulls_first);
                assert_eq!(rank(ScalarKey::Float(-0.0)), rank(ScalarKey::Float(0.0)));
                assert_eq!(rank(ScalarKey::Float(f64::NAN)), rank(ScalarKey::Float(-f64::NAN)));
                assert_eq!(rank(ScalarKey::Float(f64::NAN)) < rank(ScalarKey::Float(f64::INFINITY)), descending);
                assert_eq!(encode_numeric_key(order, ScalarKey::Signed(0)), None);
                let integer = WindowNumericOrderColumn { float: false, ..order };
                let rank = |n| encode_numeric_key(integer, ScalarKey::Signed(n)).unwrap();
                assert_eq!(rank(i64::MAX) < rank(i64::MIN), descending);
                assert_eq!(encode_numeric_key(integer, ScalarKey::Float(0.0)), None);
            }
        }
    }
}
