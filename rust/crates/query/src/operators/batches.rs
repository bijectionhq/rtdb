use super::{BatchInput, BatchShape, batches_step::{self, Expansion, UnnestInput}, join_sides, row_slice::RowSlice};
use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::{Expr, Schema, SetOperator};
use super::{hash_spill::{self, BufferedInput, HashLayout, HashPartitions, HashWriter, hash_memory}, spill::SpillAccess};
use super::keys::{BatchKeyIndex, KeyWork};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, PredicateSelection, poll_nested_batch};
use rtdb_value::error::Result;

use super::{EmittedRelation, RuntimeSchema, expression_execution::ExpressionExecution, invalid,
    trace::{OperatorFlag, OperatorObservation}};

pub struct BatchUnion { left: Option<BoxBatchCursor>, right: BoxBatchCursor }

impl BatchUnion {
    pub fn new(left: BoxBatchCursor, right: BoxBatchCursor) -> Self {
        Self { left: Some(left), right }
    }

    pub fn observing(self, observation: &dyn OperatorObservation) -> Self {
        observation.set_flag(OperatorFlag::UnionAllColumnar, true);
        self
    }
}

pub struct BatchLimit {
    input: Option<BoxBatchCursor>,
    slice: RowSlice,
    context: Arc<dyn BatchWork + Send>,
}

impl BatchLimit {
    pub fn new(mut input: BoxBatchCursor, offset: u64, remaining: Option<u64>, context: Arc<dyn BatchWork + Send>) -> Self {
        if let Some(rows) = remaining.and_then(|take| offset.checked_add(take))
            .and_then(|total| usize::try_from(total).ok()).and_then(std::num::NonZeroUsize::new)
        {
            input.request_prefix(rows);
        }
        Self { input: Some(input), slice: RowSlice::new(offset, remaining), context }
    }
}

fn advance_limit(input: &mut BoxBatchCursor, slice: &mut RowSlice) -> Result<bool> {
    if batches_step::skip_pages(slice.offset()) {
        let skipped = input.skip_complete_pages(slice.offset())?;
        if !slice.pass(skipped) { return Err(super::broken("An input skipped rows past the offset")); }
    }
    Ok(!slice.is_done())
}

#[async_trait]
impl BatchCursor for BatchLimit {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.context.check_cancelled()?;
            if self.slice.is_done() { self.input = None; }
            let Some(input) = &mut self.input else { return Ok(None); };
            if !advance_limit(input, &mut self.slice)? { self.input = None; return Ok(None); }
            let Some(batch) = poll_nested_batch(input.as_mut()).await? else { self.input = None; return Ok(None); };
            let (start, count) = self.slice.take(batch.len);
            if !batches_step::nonempty(count) { continue; }
            if self.slice.is_done() { self.input = None; }
            return batch.slice(start, count, self.context.memory()).map(Some);
        }
    }
}

#[async_trait]
impl BatchCursor for BatchUnion {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(left) = &mut self.left {
            while let Some(batch) = left.next_batch().await? {
                if batches_step::nonempty(batch.len) { return Ok(Some(batch)); }
            }
        }
        self.left = None;
        while let Some(batch) = self.right.next_batch().await? {
            if batches_step::nonempty(batch.len) { return Ok(Some(batch)); }
        }
        Ok(None)
    }
}

enum DistinctState {
    Streaming { input: BoxBatchCursor, seen: BatchKeyIndex },
    Partitioned { partitions: HashPartitions<2>, current: Option<(BoxBatchCursor, BatchKeyIndex)> },
    Done,
}

pub struct BatchDistinct {
    state: DistinctState,
    schema: Arc<RuntimeSchema>,
    context: Arc<dyn KeyWork + Send>,
    layout: HashLayout,
    shape: BatchShape,
    spill: SpillAccess,
    memory_limit: usize,
}

impl BatchDistinct {
    pub fn new(input: BatchInput, schema: Arc<RuntimeSchema>, context: Arc<dyn KeyWork + Send>, spill: SpillAccess) -> Result<Self> {
        let seen = BatchKeyIndex::new(context.as_ref())?;
        let memory_limit = hash_memory(context.memory());
        let BatchInput { batches: input, shape } = input;
        let layout = HashLayout::set(Arc::new(schema.schema().clone()), shape);
        Ok(Self { state: DistinctState::Streaming { input, seen }, schema, context, layout, shape, spill, memory_limit })
    }

    fn select(&self, seen: &mut BatchKeyIndex, batch: &ColumnBatch) -> Result<PredicateSelection> {
        PredicateSelection::build(batch.len, self.context.memory(), |bits| {
            seen.distinct(batch, self.shape, bits, self.context.as_ref(), self.schema.schema(), |_, _| Ok(true))
        })
    }

    async fn partition(&mut self, seen: BatchKeyIndex, batch: ColumnBatch, input: BoxBatchCursor) -> Result<DistinctState> {
        let work = self.context.as_ref();
        let memory = work.memory();
        let mut seeds = HashWriter::new(self.layout.clone(), &self.spill, memory).await?;
        let (pages, inventory) = seen.into_pages();
        for (page, _) in pages { seeds.append(page, work).await?; }
        drop(inventory);
        let seeds = seeds.finish(work).await?;
        let mut unseen = HashWriter::new(self.layout.clone(), &self.spill, memory).await?;
        unseen.append(batch, work).await?;
        unseen.extend(input, work).await?;
        let unseen = unseen.finish(work).await?;
        let partitions = HashPartitions::new([seeds, unseen], [self.layout.clone(), self.layout.clone()],
            self.spill.clone(), self.memory_limit, memory)?;
        Ok(DistinctState::Partitioned { partitions, current: None })
    }
}

use batches_step::DistinctPage;
type DistinctRead = DistinctPage<DistinctState, ColumnBatch, PredicateSelection>;

impl BatchDistinct {
    async fn stream_page(&mut self, mut input: BoxBatchCursor, mut seen: BatchKeyIndex) -> Result<DistinctRead> {
        let Some(batch) = poll_nested_batch(input.as_mut()).await? else { return Ok(DistinctPage::End); };
        let Some(estimate) = super::batch_shape::estimate_distinct(seen.len(), batch.len) else {
            return Ok(DistinctPage::Advance(DistinctState::Streaming { input, seen }));
        };
        let forced = estimate
            && super::batch_shape::spill_distinct(
                seen.len(), self.layout.cost(&batch, self.context.memory())?, self.memory_limit,
            );
        let selection = batches_step::stream_distinct(forced, || {
            self.select(&mut seen, &batch).map_err(|error| (error.is_memory_exhausted(), error))
        })?;
        let Some(selection) = selection else {
            return Ok(DistinctPage::Advance(self.partition(seen, batch, input).await?));
        };
        let next = DistinctState::Streaming { input, seen };
        Ok(batches_step::distinct_page_step(next, batch, selection.is_empty(), selection))
    }

    async fn partition_page(
        &mut self, mut partitions: HashPartitions<2>, current: Option<(BoxBatchCursor, BatchKeyIndex)>,
    ) -> Result<DistinctRead> {
        let (mut input, mut seen) = match current {
            Some(current) => current,
            None => {
                let Some([mut seeds, unseen]) = partitions.next(self.context.as_ref()).await? else { return Ok(DistinctPage::End); };
                let mut seen = BatchKeyIndex::new(self.context.as_ref())?;
                while let Some(seed) = seeds.next_batch().await? {
                    seen.build(seed, self.shape, self.context.as_ref())?;
                }
                (unseen, seen)
            }
        };
        let Some(batch) = input.next_batch().await? else {
            return Ok(DistinctPage::Advance(DistinctState::Partitioned { partitions, current: None }));
        };
        let selection = self.select(&mut seen, &batch)?;
        let next = DistinctState::Partitioned { partitions, current: Some((input, seen)) };
        Ok(batches_step::distinct_page_step(next, batch, selection.is_empty(), selection))
    }
}

#[async_trait]
impl BatchCursor for BatchDistinct {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let mut state = std::mem::replace(&mut self.state, DistinctState::Done);
        loop {
            self.context.check_cancelled()?;
            let read = match state {
                DistinctState::Streaming { input, seen } => self.stream_page(input, seen).await?,
                DistinctState::Partitioned { partitions, current } => self.partition_page(partitions, current).await?,
                DistinctState::Done => return Ok(None),
            };
            match read {
                DistinctPage::End => return Ok(None),
                DistinctPage::Advance(next) => state = next,
                DistinctPage::Emit(next, batch, selection) => {
                    self.state = next;
                    return batch.select_predicate(&selection, self.context.memory()).map(Some);
                }
            }
        }
    }
}

fn validate_set_types(runtime: &EmittedRelation) -> Result<()> {
    let left = runtime.child(0)?;
    let right = runtime.child(1)?;
    for (left, right) in left.schema().fields().iter().zip(right.schema().fields()) {
        rtdb_plan::validate_equality_types(&left.data_type, &right.data_type)?;
    }
    Ok(())
}

type SetState = batches_step::SetState<[BoxBatchCursor; 2], SetRun, HashPartitions<2>>;

struct SetRun {
    left: BoxBatchCursor,
    seen: BatchKeyIndex,
    built: BatchKeyIndex,
}

/// `INTERSECT` and `EXCEPT`. Each left row is kept or dropped by `join_sides::keeps_member`, as a semi or an anti join
/// decides it, given whether a right row equals it. With `all`, a right row matches one left row only, so copies are
/// counted (Lean `Semantics.intersectAll_step`, `exceptAll_step`). Without it, the first copy of a row is decided.
pub struct BatchSet {
    state: SetState,
    shape: [BatchShape; 2],
    operator: SetOperator,
    all: bool,
    runtime: Arc<EmittedRelation>,
    context: Arc<dyn KeyWork + Send>,
    spill: SpillAccess,
}

impl BatchSet {
    pub fn new(left: BatchInput, right: BatchInput, operator: SetOperator,
        all: bool, runtime: Arc<EmittedRelation>, context: Arc<dyn KeyWork + Send>, spill: SpillAccess,
    ) -> Self {
        let BatchInput { batches: left, shape: left_shape } = left;
        let BatchInput { batches: right, shape: right_shape } = right;
        Self { state: SetState::Inputs([left, right]), shape: [left_shape, right_shape],
            operator, all, runtime, context, spill }
    }

    async fn build(&mut self, [left, mut right]: [BoxBatchCursor; 2]) -> Result<SetRun> {
        let work = self.context.as_ref();
        let mut built = BatchKeyIndex::new(work)?;
        while let Some(batch) = poll_nested_batch(right.as_mut()).await? {
            built.build(batch, self.shape[1], work)?;
        }
        Ok(SetRun { left, seen: BatchKeyIndex::new(work)?, built })
    }

    async fn prepare(&mut self, [left, right]: [BoxBatchCursor; 2]) -> Result<SetState> {
        let work = self.context.as_ref();
        let left_layout = HashLayout::set(Arc::new(self.runtime.child(0)?.schema().clone()), self.shape[0]);
        let right_layout = HashLayout::set(Arc::new(self.runtime.child(1)?.schema().clone()), self.shape[1]);
        let limit = hash_memory(work.memory());
        let side = batches_step::side_budget(limit);
        let right = hash_spill::buffer(right, &right_layout, side, work, &self.spill).await?;
        let left = hash_spill::buffer(left, &left_layout, side, work, &self.spill).await?;
        let (left, right) = match (left, right) {
            (BufferedInput::Memory(left), BufferedInput::Memory(right)) => {
                let run = self.build([left.open(), right.open()]).await?;
                return Ok(SetState::Run { run, remaining: None });
            }
            inputs => inputs,
        };
        let spill = &self.spill;
        let partition = |input, layout: HashLayout| async move {
            match input {
                BufferedInput::Disk(file) => Ok(file),
                BufferedInput::Memory(buffer) => {
                    let mut writer = HashWriter::new(layout, spill, work.memory()).await?;
                    writer.extend(buffer.open(), work).await?;
                    writer.finish(work).await
                }
            }
        };
        let left = partition(left, left_layout.clone()).await?;
        let right = partition(right, right_layout.clone()).await?;
        let partitions = HashPartitions::new([left, right], [left_layout, right_layout], self.spill.clone(), limit, work.memory())?;
        Ok(SetState::Partitions(partitions))
    }

    async fn next(&mut self, run: &mut SetRun) -> Result<Option<ColumnBatch>> {
        let context = self.context.as_ref();
        let memory = context.memory();
        while let Some(batch) = poll_nested_batch(run.left.as_mut()).await? {
            if !batches_step::nonempty(batch.len) { continue; }
            validate_set_types(&self.runtime)?;
            let selection = PredicateSelection::build(batch.len, memory, |bits| {
                let intersect = self.operator == SetOperator::Intersect;
                let shape = self.shape[0];
                batches_step::set_selection(self.all, (&mut *run, bits),
                    |(run, bits), consume| {
                        rtdb_storage_encoding::walks::each(&mut (&mut run.built, bits), 0..batch.len, |(built, bits), row| {
                            context.check_cancelled_at(row)?;
                            let matched = built.matches(&batch, row, shape, consume, context)?;
                            bits.append(join_sides::keeps_member(intersect, matched));
                            Ok(())
                        })
                    },
                    |(run, bits), consume| {
                        run.seen.distinct(&batch, shape, bits, context, self.runtime.child(0)?.schema(), |hash, key| {
                            let matched = run.built.matches_key(hash, key, consume, context)?;
                            Ok(join_sides::keeps_member(intersect, matched))
                        })
                    },
                )
            })?;
            if !selection.is_empty() { return batch.select_predicate(&selection, memory).map(Some); }
        }
        Ok(None)
    }
}

#[async_trait]
impl BatchCursor for BatchSet {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let mut state = std::mem::replace(&mut self.state, SetState::Done);
        loop {
            match state {
                SetState::Inputs(inputs) => state = self.prepare(inputs).await?,
                SetState::Run { mut run, remaining } => {
                    let page = self.next(&mut run).await?;
                    let (next, page) = batches_step::set_progress(run, remaining, page);
                    if page.is_some() {
                        self.state = next;
                        return Ok(page);
                    }
                    state = next;
                }
                SetState::Partitions(mut partitions) => {
                    let Some(inputs) = partitions.next(self.context.as_ref()).await? else { return Ok(None); };
                    state = SetState::Run { run: self.build(inputs).await?, remaining: Some(partitions) };
                }
                SetState::Done => return Ok(None),
            }
        }
    }
}

pub struct BatchUnnest {
    input: BoxBatchCursor,
    source: UnnestInput,
    expr: Expr,
    schema: Schema,
    shape: BatchShape,
    ordinality: Option<String>,
    outer: bool,
    execution: ExpressionExecution,
}

impl BatchUnnest {
    pub fn new(input: BatchInput, expr: Expr, schema: Schema,
        ordinality: Option<String>, outer: bool, execution: ExpressionExecution,
    ) -> Self {
        let position = match &expr { Expr::Column { id, .. } => schema.position(*id), _ => None };
        let source = batches_step::unnest_input(position, matches!(expr, Expr::List(_)));
        Self { input: input.batches, source, expr, schema, shape: input.shape, ordinality, outer, execution }
    }
}

#[async_trait]
impl BatchCursor for BatchUnnest {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = Arc::clone(&self.execution.context);
        while let Some(batch) = poll_nested_batch(self.input.as_mut()).await? {
            let output = self.direct_expansion(&batch, context.as_ref()).await?;
            match batches_step::expansion(output.map(|page| (page.len, page))) {
                Expansion::Emit(page) => return Ok(Some(page)),
                Expansion::Skip => continue,
                Expansion::Evaluate => {}
            }
            if let Some(output) = self.expand_expression(&batch).await? {
                return Ok(Some(output));
            }
        }
        Ok(None)
    }
}


impl BatchUnnest {
    async fn direct_expansion(&mut self, batch: &ColumnBatch, context: &dyn BatchWork) -> Result<Option<ColumnBatch>> {
        let ordinality = self.ordinality.as_deref();
        Ok(match self.source {
            UnnestInput::Column(position) => {
                super::unnest::expand_list(batch, position, ordinality, self.outer, context)?
            }
            UnnestInput::Constructor => {
                let (column, owner) = match super::expressions::lists::numeric_constructor(&self.expr, &self.schema, batch, &self.execution).await? {
                    Some(column) => column,
                    None => self.execution.eval_expr_column(&self.expr, &self.schema, batch)?,
                };
                let expanded = super::unnest::expand_list_column(batch, (&column, &owner), ordinality, self.outer, context)?;
                Some(expanded.ok_or_else(|| rtdb_value::error::Anomaly::from_code(super::errors::LIST_RESULT, "An Arrow list constructor produced an unreadable list"))?)
            }
            UnnestInput::Evaluate => None,
        })
    }

    async fn expand_expression(&mut self, batch: &ColumnBatch) -> Result<Option<ColumnBatch>> {
        use {
            super::batch_shape::{UnnestRun, child_growth, unnest_run},
            super::expressions::BatchRow,
            rtdb_columnar::UnnestRows,
        };

        let context = self.execution.context.as_ref();
        let memory = context.memory();
        let too_large = || invalid(super::errors::UNNEST_SIZE, "Unnest output exceeds addressable memory");
        let scope = self.execution.scope()?;
        let invocation = self.execution.prepare_expression(&self.expr, &self.schema, &scope)?;
        let mut runs = UnnestRows::new(memory)?;
        let mut inventory = memory.reserve(256)?;
        let mut children = Vec::new();
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let evaluation = self.execution.scope()?;
            let input = BatchRow { batch, row, admit_dates: self.shape.admits_dates() };
            let capture = self.execution.evaluate_list_capture(
                &evaluation, &invocation, rtdb_eval::ExpressionRow::Borrowed(&input),
            )?;
            let child = captured_list(capture, memory)?;
            let (number, child) = match unnest_run(child, self.outer, children.len()).ok_or_else(too_large)? {
                UnnestRun::Skip => continue,
                UnnestRun::Pad => {
                    runs.push(row, None, self.ordinality.is_some(), memory)?;
                    continue;
                }
                UnnestRun::Append(number, page) => (number, page),
            };
            runs.push(row, Some((number, 0..child.len)), self.ordinality.is_some(), memory)?;
            if batches_step::full(children.len(), children.capacity()) {
                let (additional, bytes) = child_growth(children.capacity(), std::mem::size_of::<ColumnBatch>())
                    .ok_or_else(too_large)?;
                let charge = memory.reserve(bytes)?;
                children.reserve_exact(additional);
                inventory = charge;
            }
            children.push(child);
        }
        let output = super::unnest::expand_evaluated_lists(&batch, runs, &children, self.ordinality.as_deref(), self.outer, context);
        drop((children, inventory));
        output
    }
}

fn captured_list(
    capture: rtdb_eval::parameters::OverlayValue, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    use super::list::batch_from_packed_list;
    use rtdb_columnar::size_error;
    use rtdb_eval::parameters::OverlayValue;
    Ok(match capture {
        OverlayValue::Arrow(binding) => {
            let span = binding.list_cell().and_then(|(cell, backing)| {
                cell.sequence_range().and_then(|(field, array, rows)| {
                    batches_step::child_span((field, array, backing), rows.start, rows.end)
                })
            });
            if let Some(((field, array, backing), start, len)) = span {
                let bytes = batches_step::field_charge(field.size()).ok_or_else(size_error)?;
                let reservation = memory.reserve(bytes)?;
                Some(batch_from_packed_list(array.slice(start, len), Arc::new(field.clone()), reservation, Some(Arc::clone(backing)))?)
            } else {
                None
            }
        }
        OverlayValue::Scalar(value) => return scalar_list(value, memory),
    })
}

fn scalar_list(
    value: rtdb_storage_encoding::value::Value, memory: &Arc<rtdb_budget::memory::MemoryBudget>,
) -> Result<Option<ColumnBatch>> {
    use {rtdb_value::error::Anomaly, rtdb_storage_encoding::value::Value};
    use rtdb_columnar::pack_evaluated_column;
    let elements = match value {
        Value::Null | Value::Undefined => Vec::new(),
        Value::List(items) | Value::FixedSizeList(items) => items.into_values(),
        Value::Set(items) => items,
        _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "UNNEST requires a list or set value")),
    };
    if !batches_step::nonempty(elements.len()) { return Ok(None); }
    let (column, custody) = pack_evaluated_column(&elements, memory)?;
    let mut child = ColumnBatch::settled(Vec::new(), elements.len(), memory.reserve(256)?)?;
    child.append_column(column, custody, memory)?;
    Ok(Some(child))
}
