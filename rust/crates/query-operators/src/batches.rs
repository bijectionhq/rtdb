#[path = "batches_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod batches_step;

use crate::{BatchInput, BatchShape, join_sides, row_slice::RowSlice};
use std::ops::ControlFlow;
use std::sync::Arc;
use rtdb_budget::memory::MemoryBudget;

use async_trait::async_trait;
use rtdb_plan::{Expr, Schema, SetOperator};
use crate::{hash_spill::{self, BufferedInput, HashLayout, HashPartitions, HashWriter, hash_memory}, spill::SpillAccess};
use crate::keys::{BatchKeyIndex, KeyWork};
use rtdb_columnar::{BatchCursor, BatchWork, BoxBatchCursor, ColumnBatch, PredicateSelection, poll_nested_batch};
use rtdb_value::error::Result;

use crate::{EmittedRelation, RuntimeSchema, expression_execution::ExpressionExecution, invalid,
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
    pub fn new(input: BoxBatchCursor, offset: u64, remaining: Option<u64>, context: Arc<dyn BatchWork + Send>) -> Self {
        Self { input: Some(input), slice: RowSlice::new(offset, remaining), context }
    }
}

#[async_trait]
impl BatchCursor for BatchLimit {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.context.check_cancelled()?;
            if self.slice.is_done() { self.input = None; }
            let Some(input) = &mut self.input else { return Ok(None); };
            if !skip_offset(&mut self.slice, input.as_mut())? { self.input = None; return Ok(None); }
            let Some(batch) = poll_nested_batch(input.as_mut()).await? else { self.input = None; return Ok(None); };
            let (start, count) = self.slice.take(batch.len);
            if !batches_step::nonempty(count) { continue; }
            if self.slice.is_done() { self.input = None; }
            return batch.slice(start, count, self.context.memory()).map(Some);
        }
    }
}

fn skip_offset(slice: &mut RowSlice, input: &mut dyn BatchCursor) -> Result<bool> {
    if batches_step::skip_pages(slice.offset()) {
        let skipped = input.skip_complete_pages(slice.offset())?;
        if !slice.pass(skipped) { return Err(crate::broken("An input skipped rows past the offset")); }
    }
    Ok(!slice.is_done())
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

type DistinctTurn = ControlFlow<Option<ColumnBatch>, DistinctState>;

impl BatchDistinct {
    fn try_stream(&self, seen: &mut BatchKeyIndex, batch: &ColumnBatch) -> Result<Option<PredicateSelection>> {
        if batches_step::estimate_needed(seen.len(), batch.len) {
            let cost = self.layout.cost(batch, self.context.memory())?;
            if batches_step::spill_required(cost, batches_step::seen_bytes(seen.len()), self.memory_limit) {
                return Ok(None);
            }
        }
        match self.select(seen, batch) {
            Ok(selection) => Ok(Some(selection)),
            Err(error) if error.is_memory_exhausted() => Ok(None),
            Err(error) => Err(error),
        }
    }

    fn selected(&mut self, state: DistinctState, batch: ColumnBatch, selection: PredicateSelection) -> Result<DistinctTurn> {
        if selection.is_empty() { return Ok(ControlFlow::Continue(state)); }
        self.state = state;
        Ok(ControlFlow::Break(Some(batch.select_predicate(&selection, self.context.memory())?)))
    }

    async fn stream(&mut self, mut input: BoxBatchCursor, mut seen: BatchKeyIndex) -> Result<DistinctTurn> {
        let Some(batch) = poll_nested_batch(input.as_mut()).await? else { return Ok(ControlFlow::Break(None)); };
        if !batches_step::nonempty(batch.len) {
            return Ok(ControlFlow::Continue(DistinctState::Streaming { input, seen }));
        }
        let Some(selection) = self.try_stream(&mut seen, &batch)? else {
            return self.partition(seen, batch, input).await.map(ControlFlow::Continue);
        };
        self.selected(DistinctState::Streaming { input, seen }, batch, selection)
    }

    async fn read_partition(
        &mut self, mut partitions: HashPartitions<2>, current: Option<(BoxBatchCursor, BatchKeyIndex)>,
    ) -> Result<DistinctTurn> {
        let (mut input, mut seen) = match current {
            Some(current) => current,
            None => {
                let Some([mut seeds, unseen]) = partitions.next(self.context.as_ref()).await? else {
                    return Ok(ControlFlow::Break(None));
                };
                let mut seen = BatchKeyIndex::new(self.context.as_ref())?;
                while let Some(seed) = seeds.next_batch().await? {
                    seen.build(seed, self.shape, self.context.as_ref())?;
                }
                (unseen, seen)
            }
        };
        let Some(batch) = input.next_batch().await? else {
            return Ok(ControlFlow::Continue(DistinctState::Partitioned { partitions, current: None }));
        };
        let selection = self.select(&mut seen, &batch)?;
        self.selected(DistinctState::Partitioned { partitions, current: Some((input, seen)) }, batch, selection)
    }
}

#[async_trait]
impl BatchCursor for BatchDistinct {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let mut state = std::mem::replace(&mut self.state, DistinctState::Done);
        loop {
            self.context.check_cancelled()?;
            let turn = match state {
                DistinctState::Streaming { input, seen } => self.stream(input, seen).await?,
                DistinctState::Partitioned { partitions, current } => self.read_partition(partitions, current).await?,
                DistinctState::Done => return Ok(None),
            };
            match turn {
                ControlFlow::Continue(next) => state = next,
                ControlFlow::Break(batch) => return Ok(batch),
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

enum SetState {
    Inputs([BoxBatchCursor; 2]),
    Memory(SetRun),
    Disk { partitions: HashPartitions<2>, current: Option<SetRun> },
    Done,
}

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
        let right = hash_spill::buffer(right, &right_layout, batches_step::side_budget(limit), work, &self.spill).await?;
        let left = hash_spill::buffer(left, &left_layout, batches_step::side_budget(limit), work, &self.spill).await?;
        let (left, right) = match (left, right) {
            (BufferedInput::Memory(left), BufferedInput::Memory(right)) => {
                return self.build([left.open(), right.open()]).await.map(SetState::Memory);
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
        Ok(SetState::Disk { partitions, current: None })
    }

    async fn disk_run(&mut self, current: Option<SetRun>, partitions: &mut HashPartitions<2>) -> Result<Option<SetRun>> {
        if let Some(run) = current { return Ok(Some(run)); }
        let Some(inputs) = partitions.next(self.context.as_ref()).await? else { return Ok(None); };
        self.build(inputs).await.map(Some)
    }

    async fn next(&mut self, run: &mut SetRun) -> Result<Option<ColumnBatch>> {
        let context = self.context.as_ref();
        let memory = context.memory();
        while let Some(batch) = poll_nested_batch(run.left.as_mut()).await? {
            if !batches_step::nonempty(batch.len) { continue; }
            validate_set_types(&self.runtime)?;
            let selection = self.set_selection(run, &batch)?;
            if !selection.is_empty() { return batch.select_predicate(&selection, memory).map(Some); }
        }
        Ok(None)
    }

    fn set_selection(&self, run: &mut SetRun, batch: &ColumnBatch) -> Result<PredicateSelection> {
        let context = self.context.as_ref();
        PredicateSelection::build(batch.len, context.memory(), |bits| {
            let intersect = self.operator == SetOperator::Intersect;
            if self.all {
                for row in 0..batch.len {
                    context.check_cancelled_at(row)?;
                    bits.append(join_sides::keeps_member(intersect, run.built.matches(batch, row, self.shape[0], true, context)?));
                }
                Ok(())
            } else {
                run.seen.distinct(batch, self.shape[0], bits, context, self.runtime.child(0)?.schema(), |hash, key| {
                    Ok(join_sides::keeps_member(intersect, run.built.matches_key(hash, key, false, context)?))
                })
            }
        })
    }
}

#[async_trait]
impl BatchCursor for BatchSet {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let mut state = std::mem::replace(&mut self.state, SetState::Done);
        loop {
            match state {
                SetState::Inputs(inputs) => state = self.prepare(inputs).await?,
                SetState::Memory(mut run) => {
                    let batch = self.next(&mut run).await?;
                    if batch.is_some() { self.state = SetState::Memory(run); }
                    return Ok(batch);
                }
                SetState::Disk { mut partitions, current } => {
                    let Some(mut run) = self.disk_run(current, &mut partitions).await? else { return Ok(None); };
                    if let Some(batch) = self.next(&mut run).await? {
                        self.state = SetState::Disk { partitions, current: Some(run) };
                        return Ok(Some(batch));
                    }
                    state = SetState::Disk { partitions, current: None };
                }
                SetState::Done => return Ok(None),
            }
        }
    }
}

pub struct BatchUnnest {
    input: BoxBatchCursor,
    position: Option<usize>,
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
        Self { input: input.batches, position, expr, schema, shape: input.shape, ordinality, outer, execution }
    }
}

#[async_trait]
impl BatchCursor for BatchUnnest {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        while let Some(batch) = poll_nested_batch(self.input.as_mut()).await? {
            if let Some(output) = self.expand_column(&batch).await? {
                if output.len != 0 { return Ok(Some(output)); }
                continue;
            }
            if let Some(output) = self.expand_expression(&batch).await? {
                return Ok(Some(output));
            }
        }
        Ok(None)
    }
}


impl BatchUnnest {
    async fn expand_column(&mut self, batch: &ColumnBatch) -> Result<Option<ColumnBatch>> {
        let context = Arc::clone(&self.execution.context);
        let ordinality = self.ordinality.as_deref();
        let output = if let Some(position) = self.position {
            crate::unnest::expand_list(batch, position, ordinality, self.outer, context.as_ref())?
        } else if matches!(self.expr, Expr::List(_)) {
            let (column, owner) = match crate::expressions::lists::numeric_constructor(&self.expr, &self.schema, batch, &self.execution).await? {
                Some(column) => column,
                None => self.execution.eval_expr_column(&self.expr, &self.schema, batch)?,
            };
            let expanded = crate::unnest::expand_list_column(batch, (&column, &owner), ordinality, self.outer, context.as_ref())?;
            Some(expanded.ok_or_else(|| rtdb_value::error::Anomaly::from_code(crate::errors::LIST_RESULT, "An Arrow list constructor produced an unreadable list"))?)
        } else {
            None
        };
        Ok(output)
    }

    async fn expand_expression(&mut self, batch: &ColumnBatch) -> Result<Option<ColumnBatch>> {
        use crate::expressions::BatchRow;
        use rtdb_columnar::UnnestRows;

        let context = self.execution.context.as_ref();
        let memory = context.memory();
        let too_large = || invalid(crate::errors::UNNEST_SIZE, "Unnest output exceeds addressable memory");
        let scope = self.execution.scope()?;
        let invocation = self.execution.prepare_expression(&self.expr, &self.schema, &scope)?;
        let mut runs = UnnestRows::new(memory)?;
        let mut inventory = memory.reserve(256)?;
        let mut children = Vec::new();
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let evaluation = self.execution.scope()?;
            let input = BatchRow { batch, row, admit_dates: self.shape.admits_dates() };
            let value = self.execution.evaluate_list_capture(
                &evaluation, &invocation, rtdb_eval::ExpressionRow::Borrowed(&input),
            )?;
            let child = list_child(value, memory)?;
            let Some(child) = child else {
                if self.outer { runs.push(row, None, self.ordinality.is_some(), memory)?; }
                continue;
            };
            runs.push(row, Some((batches_step::child_number(children.len()), 0..child.len)), self.ordinality.is_some(), memory)?;
            if batches_step::full(children.len(), children.capacity()) {
                let capacity = batches_step::next_capacity(children.capacity()).ok_or_else(too_large)?;
                let bytes = capacity.checked_mul(std::mem::size_of::<ColumnBatch>())
                    .and_then(batches_step::inventory_charge).ok_or_else(too_large)?;
                let charge = memory.reserve(bytes)?;
                children.reserve_exact(capacity - children.len());
                inventory = charge;
            }
            children.push(child);
        }
        let output = crate::unnest::expand_evaluated_lists(&batch, runs, &children, self.ordinality.as_deref(), self.outer, context);
        drop((children, inventory));
        output
    }
}

fn list_child(value: rtdb_eval::parameters::OverlayValue, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    use crate::list::batch_from_packed_list;
    use rtdb_columnar::size_error;
    use rtdb_eval::parameters::OverlayValue;

    Ok(match value {
        OverlayValue::Arrow(binding) => {
            let span = binding.list_cell().and_then(|(cell, backing)| {
                cell.sequence_range().map(|(field, array, rows)| (field, array, rows, backing))
            });
            if let Some((field, array, rows, backing)) = span.filter(|(_, _, rows, _)| !rows.is_empty()) {
                let bytes = batches_step::field_charge(field.size()).ok_or_else(size_error)?;
                let reservation = memory.reserve(bytes)?;
                Some(batch_from_packed_list(array.slice(rows.start, rows.len()), Arc::new(field.clone()), reservation, Some(Arc::clone(backing)))?)
            } else {
                None
            }
        }
        OverlayValue::Scalar(value) => return scalar_child(value, memory),
    })
}

fn scalar_child(value: rtdb_value::value::Value, memory: &Arc<MemoryBudget>) -> Result<Option<ColumnBatch>> {
    use rtdb_columnar::pack_evaluated_column;
    use rtdb_value::{error::Anomaly, value::Value};

    let elements = match value {
        Value::Null | Value::Undefined => Vec::new(),
        Value::List(items) | Value::FixedSizeList(items) => items.into_values(),
        Value::Set(items) => items,
        _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "UNNEST requires a list or set value")),
    };
    Ok(if elements.is_empty() {
        None
    } else {
        let (column, custody) = pack_evaluated_column(&elements, memory)?;
        let mut child = ColumnBatch::settled(Vec::new(), elements.len(), memory.reserve(256)?)?;
        child.append_column(column, custody, memory)?;
        Some(child)
    })
}
