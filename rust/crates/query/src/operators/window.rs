use super::{BatchInput, BatchShape};
use std::{collections::VecDeque, ops::Range, sync::Arc};
use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Binder, ColumnId, Schema, SortExpr, WindowExpr, WindowFunction};
use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::error::Result};
use super::{invalid, sort::{BatchSort, SortWork}};
use super::group_table::GroupIndex;
use super::keys::KeyWork;
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, gather_nullable_column, ordinal_column_by, poll_nested_batch};
use rtdb_columnar::spans::{ColumnSpan, lend_column_span, lend_column_spans};
use super::ScalarKey;
use super::run_starts;
use rtdb_scalar::window_target;

mod order;
pub use order::InputOrder;
mod top_k;
pub use top_k::{RowNumberLimit, TopKWindow};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod window_step;
use window_step::TextCell;

pub struct BatchWindow {
    input: Option<BoxBatchCursor>,
    schema: Schema,
    partition_column: Option<usize>,
    expressions: Vec<WindowExpr>,
    ready: Option<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)>,
    ordered_input: Option<(InputOrder, WindowSort)>,
    observes_operators: bool,
    observation: Arc<dyn super::trace::OperatorObservation>,
    work: Arc<dyn SortWork>,
}

impl BatchWindow {
    pub fn supports(schema: &Schema, partition_by: &[ColumnId], order_by: &[SortExpr], _expressions: &[WindowExpr]) -> bool {
        partition_by.iter().all(|column| schema.position(*column).is_some())
            && (order_by.is_empty() || BatchSort::supports(schema, order_by))
    }

    pub fn new(input: BatchInput, schema: Schema, partition_by: &[ColumnId], order_by: Vec<SortExpr>, expressions: &[WindowExpr],
        work: Arc<dyn SortWork>, observes_operators: bool) -> Result<Self> {
        Self::with_input_order(input, schema, partition_by, order_by, expressions, work, observes_operators, None)
    }

    pub fn with_input_order(
        input: BatchInput, schema: Schema, partition_by: &[ColumnId], mut order_by: Vec<SortExpr>, expressions: &[WindowExpr],
        work: Arc<dyn SortWork>, observes_operators: bool, input_order: Option<InputOrder>,
    ) -> Result<Self> {
        let BatchInput { batches: input, shape } = input;
        let mut input: BoxBatchCursor = Box::new(WindowInput { input, context: Arc::clone(&work) });
        let mut sort_schema = schema.clone();
        let partition_column = if partition_by.is_empty() { None } else {
            let logical = LogicalType::Scalar(ScalarType::I64);
            let mut binder = Binder::after(&schema)?;
            let field = binder.field("", None, logical.clone())?;
            order_by.insert(0, SortExpr { expr: field.expression(), descending: false, nulls_first: false });
            let arrow = Arc::new(rtdb_columnar::to_field(&field.name, &logical)?);
            let context = Arc::clone(&work);
            let partitions = WindowPartitions::new(&schema, partition_by, context.as_ref())?;
            input = Box::new(PartitionBatches { input, context, partitions, arrow, logical, shape });
            sort_schema = schema.concat(&Schema::new(vec![field])?)?;
            Some(schema.len())
        };
        let sort = WindowSort { schema: sort_schema, order_by, shape };
        let (input, ordered_input) = match input_order {
            Some(proof) => (input, Some((proof, sort))),
            None => (sort.open(input, Arc::clone(&work))?, None),
        };
        Ok(Self { input: Some(input), schema, partition_column, expressions: expressions.to_vec(), ready: None,
            ordered_input, observes_operators, observation: super::trace::discarding_operator_observation(), work })
    }

    pub fn observing(mut self, observation: Arc<dyn super::trace::OperatorObservation>) -> Self {
        if self.observes_operators {
            observation.set_value(super::trace::OperatorCounter::InputOrderReused, 0);
        }
        self.observation = observation;
        self
    }

    async fn evaluate(&mut self, input: BoxBatchCursor) -> Result<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)> {
        let mut held = self.gather(input).await?;
        let (partitions, _storage) = self.take_partitions(&mut held)?;
        let total = held.total;
        let group = |index: usize| run_starts::partition(&partitions, total, index);
        for expression in &self.expressions {
            self.append_expression(expression, &mut held, group)?;
        }
        Ok((held.batches.into(), held.inventory))
    }

    /// Holds every page of the input. While the input keeps the order that it promised, no sort runs.
    async fn gather(&mut self, mut input: BoxBatchCursor) -> Result<HeldPages> {
        let memory = self.work.memory();
        let page_rows = self.work.as_ref().options().batch_rows;
        let mut held = HeldPages { batches: Vec::new(), offsets: Vec::new(), total: 0, inventory: memory.reserve(256)? };
        let mut ordered_input = self.ordered_input.take();
        let mut short_page = false;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            if batch.len == 0 { continue; }
            let storage = held.storage_with_next()?;
            if let Some((proof, _)) = &ordered_input {
                if !held.keeps_order(proof, &batch, storage, short_page, page_rows) {
                    input = held.replayed(ordered_input.take(), batch, input, &self.work)?;
                    continue;
                }
                short_page = window_step::is_short(batch.len, page_rows);
            } else {
                held.admit(storage)?;
            }
            held.push(batch)?;
            if ordered_input.is_some() { rtdb_effects::consume_budget().await; }
        }
        drop(input);
        self.tell_reuse(window_step::spares_sort(ordered_input.is_some(), held.total));
        Ok(held)
    }

    fn tell_reuse(&self, reused_order: bool) {
        if self.observes_operators {
            self.observation.set_value(super::trace::OperatorCounter::InputOrderReused, u64::from(reused_order));
        }
    }

    /// The rows where the partitions start. It takes the partition column out of the pages.
    fn take_partitions(&self, held: &mut HeldPages) -> Result<(Vec<usize>, Arc<MemoryReservation>)> {
        let mut partitions = Vec::new();
        let mut storage = self.work.memory().reserve(0)?;
        let Some(position) = self.partition_column else { return Ok((partitions, storage)); };
        let mut previous = None;
        for (batch, &start) in held.batches.iter_mut().zip(&held.offsets) {
            let (column, _owner) = batch.remove_column(position);
            for row in 0..batch.len {
                self.work.check_cancelled_at(row)?;
                let group = partition_at(&column, row)?;
                if !window_step::begins_partition(previous, group) { continue; }
                let bound = window_step::storage_with_next(partitions.len(), 4 * std::mem::size_of::<usize>()).ok_or_else(window_size)?;
                super::sole(&mut storage)?.cover(bound)?;
                partitions.push(start + row);
                previous = Some(group);
            }
        }
        Ok((partitions, storage))
    }

    fn append_expression(
        &self, expression: &WindowExpr, held: &mut HeldPages, group: impl Fn(usize) -> (usize, usize) + Copy,
    ) -> Result<()> {
        let memory = self.work.memory();
        let _suffixes = self.reserve_entries(held.batches.len(), std::mem::size_of::<(Column, Arc<MemoryReservation>)>())?;
        let mut suffixes = Vec::with_capacity(held.batches.len());
        for (batch, &start) in held.batches.iter().zip(&held.offsets) {
            suffixes.push(self.suffix(expression, held, start..start + batch.len, group)?);
        }
        for (batch, (suffix, reservation)) in held.batches.iter_mut().zip(suffixes) {
            batch.append_column(suffix, reservation, memory)?;
        }
        Ok(())
    }

    fn reserve_entries(&self, count: usize, each: usize) -> Result<Arc<MemoryReservation>> {
        self.work.memory().reserve(window_step::storage(count, each, 0).ok_or_else(window_size)?)
    }

    /// The column that `expression` gives to the rows `output` of one page.
    fn suffix(
        &self, expression: &WindowExpr, held: &HeldPages, output: Range<usize>, group: impl Fn(usize) -> (usize, usize) + Copy,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        match expression.function {
            WindowFunction::RowNumber => ordinal_column_by(output.len(), &expression.field.name, self.work.as_ref(), |row| {
                let index = output.start + row;
                window_target::row_number(group(index).0 as u64, index as u64) as i64
            }),
            WindowFunction::Lead { column, offset } | WindowFunction::Lag { column, offset } => {
                let position = self.schema.position(column).ok_or_else(|| invalid(super::errors::WINDOW_COLUMN, "Window value column is absent"))?;
                match self.lent_suffix(expression.function, held, output.clone(), position, offset, group)? {
                    Some(suffix) => Ok(suffix),
                    None => self.picked_suffix(expression.function, held, output, position, offset, group),
                }
            }
        }
    }

    /// The shifted column as spans of the pages held, or `None` where its rows have to be picked one by one.
    fn lent_suffix(
        &self, function: WindowFunction, held: &HeldPages, output: Range<usize>, position: usize, offset: u64,
        group: impl Fn(usize) -> (usize, usize) + Copy,
    ) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
        let memory = self.work.memory();
        let Some((source, rows)) = held.single_source(function, &output, offset, group) else {
            return self.lent_runs(function, held, output, position, offset, group);
        };
        for row in 0..output.len() {
            self.work.check_cancelled_at(row)?;
        }
        match lend_column_span(source, position, rows.clone(), memory)? {
            Some(lent) => Ok(Some(lent)),
            None => pack_shifted_text_span(super::column_at(source, position)?, rows, memory),
        }
    }

    fn lent_runs(
        &self, function: WindowFunction, held: &HeldPages, output: Range<usize>, position: usize, offset: u64,
        group: impl Fn(usize) -> (usize, usize) + Copy,
    ) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
        let rows = output.len();
        // The row-wise path reports a refused offset in cancellation order.
        if !window_step::last_row(output.start, rows).is_some_and(|row| refuse_offset(function, row as u64, offset).is_ok()) {
            return Ok(None);
        }
        let spans = shifted_runs(function, output, offset, group, &held.batches, &held.offsets);
        lend_column_spans(spans, position, rows, self.work.as_ref())
    }

    fn picked_suffix(
        &self, function: WindowFunction, held: &HeldPages, output: Range<usize>, position: usize, offset: u64,
        group: impl Fn(usize) -> (usize, usize) + Copy,
    ) -> Result<(Column, Arc<MemoryReservation>)> {
        let _picks = self.reserve_entries(output.len(), std::mem::size_of::<Option<(usize, usize)>>())?;
        let mut cells = Vec::with_capacity(output.len());
        for (row, index) in output.enumerate() {
            self.work.check_cancelled_at(row)?;
            let (lower, upper) = group(index);
            refuse_offset(function, index as u64, offset)?;
            cells.push(target(function, lower, upper, index, offset).map(|target| run_starts::place(&held.offsets, target)));
        }
        #[allow(clippy::indexing_slicing, reason = "`cells` names pages by their place in `offsets`, which has one for each page.")]
        let source = |index: usize| &held.batches[index];
        gather_nullable_column(source, &cells, position, self.work.memory())
    }
}

/// The pages of a window, with the row at which each one starts.
struct HeldPages {
    batches: Vec<ColumnBatch>,
    offsets: Vec<usize>,
    total: usize,
    inventory: Arc<MemoryReservation>,
}

impl HeldPages {
    fn storage_with_next(&self) -> Result<usize> {
        use std::mem::size_of;
        window_step::storage_with_next(self.batches.len(), 3 * size_of::<ColumnBatch>() + 2 * size_of::<usize>()).ok_or_else(window_size)
    }

    fn admit(&mut self, storage: usize) -> Result<()> {
        super::sole(&mut self.inventory)?.cover(storage)
    }

    /// Whether the next page can join the pages held without a sort.
    /// A short page can be the tail; another page would change the ordinary sort's pull boundaries.
    fn keeps_order(&mut self, proof: &InputOrder, batch: &ColumnBatch, storage: usize, after_short: bool, page_rows: usize) -> bool {
        !window_step::breaks_pages(after_short, batch.len, page_rows) && proof.admits(batch) && self.admit(storage).is_ok()
    }

    /// Hands the pages held, `batch` and the rest of the input to the ordinary sort, and holds none of them.
    fn replayed(
        &mut self, ordered: Option<(InputOrder, WindowSort)>, batch: ColumnBatch, tail: BoxBatchCursor, work: &Arc<dyn SortWork>,
    ) -> Result<BoxBatchCursor> {
        let Some((_, sort)) = ordered else {
            return Err(super::broken("A window lost its upstream order"));
        };
        let inventory = std::mem::replace(&mut self.inventory, work.memory().reserve(256)?);
        let prefix = std::mem::take(&mut self.batches).into_iter();
        self.offsets = Vec::new();
        self.total = 0;
        sort.open(Box::new(ReplayWindowInput { prefix, pending: Some(batch), tail, inventory: Some(inventory) }), Arc::clone(work))
    }

    fn push(&mut self, batch: ColumnBatch) -> Result<()> {
        let total = window_step::rows_after(self.total, batch.len)
            .ok_or_else(|| invalid(super::errors::WINDOW_COUNT, "Window row number overflow"))?;
        self.offsets.push(self.total);
        self.total = total;
        self.batches.push(batch);
        Ok(())
    }

    /// The rows that `output` reads, where one page has them all.
    fn single_source(
        &self, function: WindowFunction, output: &Range<usize>, offset: u64, group: impl Fn(usize) -> (usize, usize),
    ) -> Option<(&ColumnBatch, Range<usize>)> {
        let span = shifted_span(function, output.start, output.len(), offset, group)?;
        let (page, first) = run_starts::place(&self.offsets, span.start);
        let source = self.batches.get(page)?;
        let end = window_step::end_in_page(first, span.len(), source.len)?;
        Some((source, first..end))
    }
}

fn partition_at(column: &Column, row: usize) -> Result<i64> {
    let Some(ScalarKey::Signed(group)) = column.arrow_cell(row).and_then(ScalarKey::read) else {
        return Err(invalid(super::errors::WINDOW_PARTITION, "Window batch lacks its partition identifier"));
    };
    Ok(group)
}

/// The plain text of a cell, or a NULL. `None` for a cell that a packed text column cannot hold.
fn shifted_text(column: &Column, row: usize) -> Option<Option<&str>> {
    use arrow_schema::DataType;
    let Some((array, field, logical, row)) = column.arrow_cell(row)? else { return Some(None); };
    let read = window_step::text_cell(field.data_type() == &DataType::Null, field.is_nullable(), logical == Some(&LogicalType::Nothing),
        field.data_type() == &DataType::Utf8, field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY));
    match read {
        TextCell::Null => Some(None),
        TextCell::Text if array.is_null(row) => Some(None),
        TextCell::Text => rtdb_columnar::ArrowCell { array, field, row }.utf8().map(Some),
        TextCell::Other => None,
    }
}

fn pack_shifted_text_span(
    column: &Column, rows: Range<usize>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let strings = rows.map(|row| shifted_text(column, row));
    if strings.clone().any(|value| value.is_none()) || !strings.clone().any(|value| value.flatten().is_some()) {
        return Ok(None);
    }
    let (array, owner) = rtdb_columnar::pack_utf8_cells(strings.map(Option::unwrap), memory)?;
    let logical = LogicalType::Scalar(ScalarType::Utf8).maybe();
    let field = Arc::new(rtdb_columnar::to_field("value", &logical)?);
    Ok(Some((Column::Arrow { array, field, logical: Some(logical) }, owner)))
}

struct WindowSort {
    schema: Schema,
    order_by: Vec<SortExpr>,
    shape: BatchShape,
}

impl WindowSort {
    fn open(self, input: BoxBatchCursor, work: Arc<dyn SortWork>) -> Result<BoxBatchCursor> {
        if self.order_by.is_empty() { return Ok(input); }
        Ok(Box::new(BatchSort::new(BatchInput { batches: input, shape: self.shape }, self.schema, self.order_by, work, 0, i64::MAX as u64)?))
    }
}

struct ReplayWindowInput {
    prefix: std::vec::IntoIter<ColumnBatch>,
    pending: Option<ColumnBatch>,
    tail: BoxBatchCursor,
    inventory: Option<Arc<MemoryReservation>>,
}

#[async_trait]
impl BatchCursor for ReplayWindowInput {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(batch) = self.prefix.next() { return Ok(Some(batch)); }
        if self.inventory.is_some() {
            self.prefix = std::vec::IntoIter::default();
            self.inventory = None;
        }
        if let Some(batch) = self.pending.take() { return Ok(Some(batch)); }
        poll_nested_batch(self.tail.as_mut()).await
    }
}

struct PartitionBatches {
    input: BoxBatchCursor,
    context: Arc<dyn SortWork>,
    partitions: WindowPartitions,
    arrow: Arc<arrow_schema::Field>,
    logical: LogicalType,
    shape: BatchShape,
}

struct WindowPartitions {
    positions: Vec<usize>,
    keys: Schema,
    index: GroupIndex,
}

impl WindowPartitions {
    fn new(schema: &Schema, partition_by: &[ColumnId], context: &dyn KeyWork) -> Result<Self> {
        let positions = partition_by.iter().map(|&column| schema.position(column).ok_or_else(|| invalid(super::errors::WINDOW_COLUMN, "Window partition column is absent")))
            .collect::<Result<Vec<_>>>()?;
        let keys = Schema::new(positions.iter().enumerate().map(|(index, &position)| {
            let mut field = super::field_at(schema, position)?.clone();
            field.id = ColumnId(index as u32);
            Ok(field)
        }).collect::<Result<_>>()?)?;
        let index = GroupIndex::start(&keys, context)?;
        Ok(Self { positions, keys, index })
    }

    fn validate(&self) -> Result<()> {
        super::keys::validate_distinct_types(&self.keys)
    }

    fn identify(&mut self, batch: &ColumnBatch, shape: BatchShape, context: &impl KeyWork,
        mut visit: impl FnMut(usize, usize, bool) -> Result<()>,
    ) -> Result<()> {
        self.index.admit(batch, &self.positions, &self.keys, shape, context, |row, group, first| {
            visit(row, group, first)?;
            Ok(true)
        })
    }
}

#[async_trait]
impl BatchCursor for PartitionBatches {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let memory = self.context.memory();
        while let Some(mut batch) = poll_nested_batch(self.input.as_mut()).await? {
            self.partitions.validate()?;
            if batch.len == 0 { continue; }
            let bytes = window_step::storage(batch.len, std::mem::size_of::<i64>(), 256).ok_or_else(window_size)?;
            let reservation = memory.reserve(bytes)?;
            let mut groups = Vec::with_capacity(batch.len);
            self.partitions.identify(&batch, self.shape, &self.context, |_, group, _| {
                groups.push(i64::try_from(group).map_err(|_| invalid(super::errors::WINDOW_COUNT, "Window partition count overflow"))?);
                Ok(())
            })?;
            let array = Arc::new(arrow_array::Int64Array::from(groups));
            let group = Column::Arrow { array, field: Arc::clone(&self.arrow), logical: Some(self.logical.clone()) };
            batch.append_column(group, reservation, memory)?;
            return Ok(Some(batch));
        }
        Ok(None)
    }
}

struct WindowInput { input: BoxBatchCursor, context: Arc<dyn SortWork> }

#[async_trait]
impl BatchCursor for WindowInput {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let batch = poll_nested_batch(self.input.as_mut()).await?;
        if let Some(batch) = &batch { batch.validate_readable(self.context.as_ref())?; }
        Ok(batch)
    }
}

fn window_size() -> rtdb_value::error::Anomaly { invalid(super::errors::WINDOW_SIZE, "Window batch inventory exceeds addressable memory") }

/// The rows a run of `len` rows from `start` reads, as one span, when the run lies in one partition, every row reads
/// and no `LEAD` row is refused: verified `window_target::run_span` (Lean `Aggregates.runReads_iff`). Otherwise `None`,
/// and the run takes the run-by-run or the row-wise path, which reports a refused offset in cancellation order.
fn shifted_span(function: WindowFunction, start: usize, len: usize, offset: u64,
    group: impl Fn(usize) -> (usize, usize),
) -> Option<Range<usize>> {
    let (lower, upper) = group(start);
    let lead = matches!(function, WindowFunction::Lead { .. });
    let (first, end) = window_target::run_span(lead, lower as u64, upper as u64, start as u64, len as u64, offset)?;
    // The span lies below `upper`, a `usize`.
    Some(first as usize..end as usize)
}

fn shifted_runs<'a>(
    function: WindowFunction,
    output: Range<usize>,
    offset: u64,
    group: impl Fn(usize) -> (usize, usize) + Clone + 'a,
    batches: &'a [ColumnBatch],
    offsets: &'a [usize],
) -> impl Iterator<Item = ColumnSpan<'a>> + Clone + 'a {
    let output_end = output.end;
    let groups = std::iter::successors(Some((output.start, group(output.start))), move |&(_, (_, upper))| {
        (upper < output_end).then(|| (upper, group(upper)))
    });
    groups.flat_map(move |(start, (lower, upper))| {
        let (targets, prefix, suffix) = run_targets(function, start..upper.min(output_end), lower, upper, offset);
        (prefix > 0).then_some(ColumnSpan::Null(prefix)).into_iter()
            .chain(source_spans(targets, batches, offsets))
            .chain((suffix > 0).then_some(ColumnSpan::Null(suffix)))
    })
}

/// The rows that a run of one partition `[lower, upper)` reads, and how many of its first and last rows read none.
///
/// The rows of the run that read are decided by `window_target` at once (`lead_run_end`, `lag_run_start`: a row
/// reads exactly when the per-row decision reads), and their targets are the per-row targets of the first and
/// last such row, which are consecutive because each lies `offset` rows away.
fn run_targets(function: WindowFunction, run: Range<usize>, lower: usize, upper: usize, offset: u64) -> (Range<usize>, usize, usize) {
    let lead = matches!(function, WindowFunction::Lead { .. });
    let bound = if lead {
        window_target::lead_run_end(upper as u64, run.start as u64, run.end as u64, offset)
    } else {
        window_target::lag_run_start(lower as u64, run.start as u64, run.end as u64, offset)
    };
    let (first, end, prefix, suffix) = window_step::reading_rows(lead, run.start, run.end, bound as usize);
    if first == end { return (0..0, prefix, suffix); }
    let (from, to) = window_step::target_rows(target(function, lower, upper, first, offset), target(function, lower, upper, end - 1, offset));
    (from..to, prefix, suffix)
}

/// The rows `targets` as spans of the pages that hold them.
#[allow(clippy::indexing_slicing, reason = "The pages counted off `offsets` all exist: it starts at 0 and has one start for each page.")]
fn source_spans<'a>(
    targets: Range<usize>, batches: &'a [ColumnBatch], offsets: &'a [usize],
) -> impl Iterator<Item = ColumnSpan<'a>> + Clone + 'a {
    let (from, to) = (targets.start, targets.end);
    let pages = if from < to {
        let (first, last) = run_starts::reach(offsets, from, to);
        first..last + 1
    } else { 0..0 };
    pages.map(move |page| {
        let batch = &batches[page];
        let (first, end) = run_starts::part(offsets[page], batch.len, from, to);
        ColumnSpan::Source(batch, first..end)
    })
}

/// The row LEAD or LAG reads for the row at `index` of its partition `[lower, upper)`, `None` (NULL) outside it: the
/// verified decision of `window_target` (Lean `Aggregates.leadTarget`/`lagTarget`).
fn target(function: WindowFunction, lower: usize, upper: usize, index: usize, offset: u64) -> Option<usize> {
    let target = if matches!(function, WindowFunction::Lead { .. }) {
        window_target::lead(upper as u64, index as u64, offset)
    } else {
        window_target::lag(lower as u64, index as u64, offset)
    };
    // A target lies below `upper`, a `usize`.
    target.map(|target| target as usize)
}

/// A LEAD offset that takes a row position past the signed 64-bit range is refused, not read as NULL: verified
/// `window_target::lead_refuses` (Lean `Aggregates.leadRefused`).
fn refuse_offset(function: WindowFunction, index: u64, offset: u64) -> Result<()> {
    if matches!(function, WindowFunction::Lead { .. }) && window_target::lead_refuses(index, offset) {
        return Err(invalid(super::errors::WINDOW_OFFSET, "Window row offset overflow"));
    }
    Ok(())
}

#[async_trait]
impl BatchCursor for BatchWindow {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        self.work.check_cancelled()?;
        if let Some(input) = self.input.take() {
            self.ready = Some(self.evaluate(input).await?);
        }
        let batch = self.ready.as_mut().and_then(|(ready, _)| ready.pop_front());
        if batch.is_none() { self.ready = None; }
        Ok(batch)
    }
}

#[cfg(test)]
mod page_tests;
