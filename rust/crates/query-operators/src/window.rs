use crate::{BatchInput, BatchShape};
use std::{collections::VecDeque, ops::Range, sync::Arc};
use async_trait::async_trait;
use rtdb_budget::memory::MemoryReservation;
use rtdb_plan::{Binder, ColumnId, Schema, SortExpr, WindowExpr, WindowFunction};
use rtdb_value::{logical::{LogicalType, ScalarType}, error::Result};
use crate::{invalid, sort::{BatchSort, SortWork}};
use crate::keys::{BatchKeyIndex, KeyColumns, KeyWork};
use rtdb_columnar::{BatchCursor, BoxBatchCursor, Column, ColumnBatch, gather_nullable_column, ordinal_column_by, poll_nested_batch};
use rtdb_columnar::spans::{ColumnSpan, lend_column_span, lend_column_spans};
use crate::ScalarKey;
use crate::window_target;

mod order;
pub use order::InputOrder;
mod top_k;
pub use top_k::{RowNumberLimit, TopKWindow};

pub struct BatchWindow {
    input: Option<BoxBatchCursor>,
    schema: Schema,
    partition_column: Option<usize>,
    expressions: Vec<WindowExpr>,
    ready: Option<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)>,
    ordered_input: Option<(InputOrder, WindowSort)>,
    observes_operators: bool,
    observation: Arc<dyn crate::trace::OperatorObservation>,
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
            ordered_input, observes_operators, observation: crate::trace::discarding_operator_observation(), work })
    }

    pub fn observing(mut self, observation: Arc<dyn crate::trace::OperatorObservation>) -> Self {
        if self.observes_operators {
            observation.set_value(crate::trace::OperatorCounter::InputOrderReused, 0);
        }
        self.observation = observation;
        self
    }

    async fn evaluate(&mut self, mut input: BoxBatchCursor) -> Result<(VecDeque<ColumnBatch>, Arc<MemoryReservation>)> {
        use std::mem::size_of;
        let context = self.work.as_ref();
        let memory = context.memory();
        let mut batches = Vec::new();
        let mut offsets = Vec::new();
        let mut total = 0usize;
        let mut inventory = memory.reserve(256)?;
        let mut ordered_input = self.ordered_input.take();
        let mut short_page = false;
        while let Some(batch) = poll_nested_batch(input.as_mut()).await? {
            if batch.len == 0 { continue; }
            let entry = 3 * size_of::<ColumnBatch>() + 2 * size_of::<usize>();
            let storage = batches.len().checked_add(1usize).and_then(|count| count.checked_mul(entry))
                .and_then(|bytes| bytes.checked_add(256)).ok_or_else(window_size)?;
            let mut admit = || crate::sole(&mut inventory)?.grow_to(storage);
            if let Some((proof, _)) = &ordered_input {
                let page_rows = context.options().batch_rows;
                // A short page can be the tail; another page would change the ordinary sort's pull boundaries.
                if short_page || batch.len > page_rows || !proof.admits(&batch) || admit().is_err() {
                    let Some((_, sort)) = ordered_input.take() else {
                        return Err(crate::broken("A window lost its upstream order"));
                    };
                    let replay = ReplayWindowInput { prefix: batches.into_iter(), pending: Some(batch), tail: input,
                        inventory: Some(std::mem::replace(&mut inventory, memory.reserve(256)?)) };
                    input = sort.open(Box::new(replay), Arc::clone(&self.work))?;
                    batches = Vec::new();
                    offsets = Vec::new();
                    total = 0;
                    continue;
                }
                short_page = batch.len < page_rows;
            } else {
                admit()?;
            }
            offsets.push(total);
            total = total.checked_add(batch.len).filter(|total| i64::try_from(*total).is_ok())
                .ok_or_else(|| invalid(crate::errors::WINDOW_COUNT, "Window row number overflow"))?;
            batches.push(batch);
            if ordered_input.is_some() { rtdb_effects::consume_budget().await; }
        }
        drop(input);
        let reused_order = ordered_input.take().is_some() && total != 0;
        if self.observes_operators {
            self.observation.set_value(crate::trace::OperatorCounter::InputOrderReused, u64::from(reused_order));
        }

        let mut partitions = Vec::new();
        let mut partition_storage = memory.reserve(0)?;
        if let Some(position) = self.partition_column {
            let mut previous = None;
            for (batch, &start) in batches.iter_mut().zip(&offsets) {
                let (column, _owner) = batch.remove_column(position);
                for row in 0..batch.len {
                    context.check_cancelled_at(row)?;
                    let Some(ScalarKey::Signed(group)) = column.arrow_cell(row).and_then(ScalarKey::read) else {
                        return Err(invalid(crate::errors::WINDOW_PARTITION, "Window batch lacks its partition identifier"));
                    };
                    if previous == Some(group) { continue; }
                    let bound = partitions.len().checked_add(1).and_then(|len| len.checked_mul(4 * size_of::<usize>()))
                        .and_then(|bytes| bytes.checked_add(256)).ok_or_else(window_size)?;
                    crate::sole(&mut partition_storage)?.grow_to(bound)?;
                    partitions.push(start + row);
                    previous = Some(group);
                }
            }
        }
        let group = |index: usize| {
            let next = partitions.partition_point(|&start| start <= index);
            let lower = next.checked_sub(1).and_then(|previous| partitions.get(previous)).copied().unwrap_or(0);
            (lower, partitions.get(next).copied().unwrap_or(total))
        };

        for expression in &self.expressions {
            let _suffixes = memory.reserve(batches.len().checked_mul(size_of::<(rtdb_columnar::Column, Arc<rtdb_budget::memory::MemoryReservation>)>())
                .ok_or_else(window_size)?)?;
            let mut suffixes = Vec::with_capacity(batches.len());
            for (batch, &start) in batches.iter().zip(&offsets) {
                let suffix = match expression.function {
                    WindowFunction::RowNumber => ordinal_column_by(batch.len, &expression.field.name, context, |row| {
                        let index = start + row;
                        window_target::row_number(group(index).0 as u64, index as u64) as i64
                    })?,
                    WindowFunction::Lead { column, offset } | WindowFunction::Lag { column, offset } => {
                        let position = self.schema.position(column).ok_or_else(|| invalid(crate::errors::WINDOW_COLUMN, "Window value column is absent"))?;
                        let single_source = shifted_span(expression.function, start, batch.len, offset, group).and_then(|span| {
                            let page = offsets.partition_point(|&start| start <= span.start).checked_sub(1)?;
                            let (source, &base) = batches.get(page).zip(offsets.get(page))?;
                            (span.end - base <= source.len).then(|| (source, span.start - base..span.end - base))
                        });
                        if let Some((source, rows)) = single_source {
                            for row in 0..batch.len {
                                context.check_cancelled_at(row)?;
                            }
                            let suffix = match lend_column_span(source, position, rows.clone(), memory)? {
                                Some(lent) => Some(lent),
                                None => pack_shifted_text_span(crate::column_at(source, position)?, rows, memory)?,
                            };
                            if let Some(suffix) = suffix {
                                suffixes.push(suffix);
                                continue;
                            }
                        } else if refuse_offset(expression.function, (start + batch.len - 1) as u64, offset).is_ok() {
                            let spans = shifted_runs(expression.function, start..start + batch.len, offset, group, &batches, &offsets);
                            if let Some(suffix) = lend_column_spans(spans, position, batch.len, context)? {
                                suffixes.push(suffix);
                                continue;
                            }
                        }
                        let _picks = memory.reserve(batch.len.checked_mul(size_of::<Option<(usize, usize)>>()).ok_or_else(window_size)?)?;
                        let mut cells = Vec::with_capacity(batch.len);
                        for row in 0..batch.len {
                            context.check_cancelled_at(row)?;
                            let index = start + row;
                            let (lower, upper) = group(index);
                            refuse_offset(expression.function, index as u64, offset)?;
                            #[allow(clippy::indexing_slicing, reason = "The first offset is 0, so some page starts at or before each target.")]
                            let cell = target(expression.function, lower, upper, index, offset).map(|target| {
                                let batch = offsets.partition_point(|&start| start <= target) - 1;
                                (batch, target - offsets[batch])
                            });
                            cells.push(cell);
                        }
                        #[allow(clippy::indexing_slicing, reason = "`cells` names pages by their place in `offsets`, which has one for each page.")]
                        let source = |index: usize| &batches[index];
                        gather_nullable_column(source, &cells, position, memory)?
                    }
                };
                suffixes.push(suffix);
            }
            for (batch, (suffix, reservation)) in batches.iter_mut().zip(suffixes) {
                batch.append_column(suffix, reservation, memory)?;
            }
        }
        Ok((batches.into(), inventory))
    }
}

fn pack_shifted_text_span(
    column: &Column, rows: Range<usize>, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<(Column, Arc<MemoryReservation>)>> {
    let strings = rows.map(|row| match column.arrow_cell(row)? {
        None => Some(None),
        Some((array, field, logical, row)) => {
            use arrow_schema::DataType;
            if field.data_type() == &DataType::Null && field.is_nullable()
                && logical != Some(&LogicalType::Nothing)
            {
                return Some(None);
            }
            if field.data_type() != &DataType::Utf8 || field.metadata().contains_key(rtdb_columnar::EXTENSION_NAME_KEY) {
                return None;
            }
            let cell = rtdb_columnar::ArrowCell { array, field, row };
            if array.is_null(row) { Some(None) } else { cell.utf8().map(Some) }
        }
    });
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
    index: BatchKeyIndex,
}

impl WindowPartitions {
    fn new(schema: &Schema, partition_by: &[ColumnId], context: &dyn KeyWork) -> Result<Self> {
        let positions = partition_by.iter().map(|&column| schema.position(column).ok_or_else(|| invalid(crate::errors::WINDOW_COLUMN, "Window partition column is absent")))
            .collect::<Result<Vec<_>>>()?;
        let keys = Schema::new(positions.iter().enumerate().map(|(index, &position)| {
            let mut field = crate::field_at(schema, position)?.clone();
            field.id = ColumnId(index as u32);
            Ok(field)
        }).collect::<Result<_>>()?)?;
        Ok(Self { positions, keys, index: BatchKeyIndex::groups(context)? })
    }

    fn validate(&self) -> Result<()> {
        crate::keys::validate_distinct_types(&self.keys)
    }

    fn identify(&mut self, batch: &ColumnBatch, shape: BatchShape, context: &dyn KeyWork,
        visit: impl FnMut(usize, usize, bool) -> Result<()>,
    ) -> Result<()> {
        self.index.identify(KeyColumns::projection(batch, &self.positions), shape, context, &self.keys, visit)
    }
}

#[async_trait]
impl BatchCursor for PartitionBatches {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let memory = self.context.memory();
        while let Some(mut batch) = poll_nested_batch(self.input.as_mut()).await? {
            self.partitions.validate()?;
            if batch.len == 0 { continue; }
            let bytes = batch.len.checked_mul(std::mem::size_of::<i64>()).and_then(|bytes| bytes.checked_add(256)).ok_or_else(window_size)?;
            let reservation = memory.reserve(bytes)?;
            let mut groups = Vec::with_capacity(batch.len);
            self.partitions.identify(&batch, self.shape, self.context.as_ref(), |_, group, _| {
                groups.push(i64::try_from(group).map_err(|_| invalid(crate::errors::WINDOW_COUNT, "Window partition count overflow"))?);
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

fn window_size() -> rtdb_value::error::Anomaly { invalid(crate::errors::WINDOW_SIZE, "Window batch inventory exceeds addressable memory") }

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

#[allow(clippy::indexing_slicing, reason = "The pages counted off `offsets` all exist: it starts at 0 and has one start for each page.")]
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
        let end = upper.min(output_end);
        // The rows of the run that read are decided by `window_target` at once (`lead_run_end`, `lag_run_start`: a row
        // reads exactly when the per-row decision reads), and their targets are the per-row targets of the first and
        // last such row, which are consecutive because each lies `offset` rows away.
        let (present, prefix, suffix) = if matches!(function, WindowFunction::Lead { .. }) {
            let present_end = window_target::lead_run_end(upper as u64, start as u64, end as u64, offset) as usize;
            (start..present_end, 0, end - present_end)
        } else {
            let present_start = window_target::lag_run_start(lower as u64, start as u64, end as u64, offset) as usize;
            (present_start..end, present_start - start, 0)
        };
        let targets = if present.is_empty() { 0..0 } else {
            target(function, lower, upper, present.start, offset)
                .zip(target(function, lower, upper, present.end - 1, offset))
                .map_or(0..0, |(first, last)| first..last + 1)
        };
        let first = (!targets.is_empty()).then(|| offsets.partition_point(|&base| base <= targets.start) - 1);
        let sources = std::iter::successors(first, move |&page| {
            offsets.get(page + 1).filter(|&&next| next < targets.end).map(|_| page + 1)
        }).map(move |page| {
            let base = offsets[page];
            let batch = &batches[page];
            ColumnSpan::Source(batch, targets.start.saturating_sub(base)..(targets.end - base).min(batch.len))
        });
        (prefix > 0).then_some(ColumnSpan::Null(prefix)).into_iter()
            .chain(sources)
            .chain((suffix > 0).then_some(ColumnSpan::Null(suffix)))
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
        return Err(invalid(crate::errors::WINDOW_OFFSET, "Window row offset overflow"));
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
