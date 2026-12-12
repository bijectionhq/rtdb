use std::sync::Arc;

use async_trait::async_trait;
use rtdb_plan::{Expr, Schema, SetOperator};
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
    offset: u64,
    remaining: Option<u64>,
    context: Arc<dyn BatchWork + Send>,
}

impl BatchLimit {
    pub fn new(input: BoxBatchCursor, offset: u64, remaining: Option<u64>, context: Arc<dyn BatchWork + Send>) -> Self {
        Self { input: Some(input), offset, remaining, context }
    }
}

#[async_trait]
impl BatchCursor for BatchLimit {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        loop {
            self.context.check_cancelled()?;
            if self.remaining == Some(0) && self.offset == 0 { self.input = None; }
            let Some(input) = &mut self.input else { return Ok(None); };
            if self.offset > 0 {
                self.offset -= input.skip_complete_pages(self.offset)?;
                if self.offset == 0 && self.remaining == Some(0) { self.input = None; return Ok(None); }
            }
            let Some(batch) = poll_nested_batch(input.as_mut()).await? else { self.input = None; return Ok(None); };
            let skipped = self.offset.min(batch.len as u64) as usize;
            self.offset -= skipped as u64;
            let count = self.remaining.unwrap_or(u64::MAX).min((batch.len - skipped) as u64) as usize;
            if count == 0 { continue; }
            if let Some(remaining) = &mut self.remaining {
                *remaining -= count as u64;
                if *remaining == 0 { self.input = None; }
            }
            return batch.slice(skipped, count, self.context.memory()).map(Some);
        }
    }
}

#[async_trait]
impl BatchCursor for BatchUnion {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(left) = &mut self.left {
            while let Some(batch) = left.next_batch().await? {
                if batch.len != 0 { return Ok(Some(batch)); }
            }
        }
        self.left = None;
        while let Some(batch) = self.right.next_batch().await? {
            if batch.len != 0 { return Ok(Some(batch)); }
        }
        Ok(None)
    }
}

/// DISTINCT over its input, holding every key it has seen in memory, as XTDB's `DistinctRelationMap` does; it fails
/// when the query budget cannot hold them rather than spilling.
pub struct BatchDistinct {
    input: Option<BoxBatchCursor>,
    seen: BatchKeyIndex,
    schema: Arc<RuntimeSchema>,
    context: Arc<dyn KeyWork + Send>,
    projected: bool,
}

impl BatchDistinct {
    pub fn new(input: BoxBatchCursor, schema: Arc<RuntimeSchema>, context: Arc<dyn KeyWork + Send>, projected: bool) -> Result<Self> {
        let seen = BatchKeyIndex::new(context.as_ref())?;
        Ok(Self { input: Some(input), seen, schema, context, projected })
    }
}

#[async_trait]
impl BatchCursor for BatchDistinct {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        while let Some(input) = self.input.as_mut() {
            let Some(batch) = poll_nested_batch(input.as_mut()).await? else {
                self.input = None;
                break;
            };
            if batch.len == 0 { continue; }
            let context = self.context.as_ref();
            let memory = context.memory();
            let selection = PredicateSelection::build(batch.len, memory, |bits| {
                self.seen.distinct(&batch, self.projected, bits, context, self.schema.schema(), |_, _| Ok(true))
            })?;
            if !selection.is_empty() { return batch.select_predicate(&selection, memory).map(Some); }
        }
        Ok(None)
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

pub struct BatchSet {
    left: BoxBatchCursor,
    right: Option<(BoxBatchCursor, bool)>,
    left_projected: bool,
    operator: SetOperator,
    all: bool,
    seen: BatchKeyIndex,
    built: Option<BatchKeyIndex>,
    runtime: Arc<EmittedRelation>,
    context: Arc<dyn KeyWork + Send>,
}

impl BatchSet {
    pub fn new(left: (BoxBatchCursor, bool), right: (BoxBatchCursor, bool), operator: SetOperator,
        all: bool, runtime: Arc<EmittedRelation>, context: Arc<dyn KeyWork + Send>,
    ) -> Result<Self> {
        let seen = BatchKeyIndex::new(context.as_ref())?;
        let (left, left_projected) = left;
        Ok(Self { left, right: Some(right), left_projected, operator, all, seen, built: None, runtime, context })
    }
}

#[async_trait]
impl BatchCursor for BatchSet {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = self.context.as_ref();
        let memory = context.memory();
        if let Some((mut right, projected)) = self.right.take() {
            let mut built = BatchKeyIndex::new(context)?;
            while let Some(batch) = poll_nested_batch(right.as_mut()).await? {
                built.build(batch, projected, context)?;
            }
            self.built = Some(built);
        }
        while let Some(batch) = poll_nested_batch(self.left.as_mut()).await? {
            if batch.len == 0 { continue; }
            validate_set_types(&self.runtime)?;
            let selection = PredicateSelection::build(batch.len, memory, |bits| {
                let built = self.built.as_mut().ok_or_else(|| invalid(crate::errors::SET_STATE, "Set input was not built"))?;
                let left_projected = self.left_projected;
                let all = self.all;
                let intersect = self.operator == SetOperator::Intersect;
                if all {
                    for row in 0..batch.len {
                        context.check_cancelled_at(row)?;
                        bits.append(built.matches(&batch, row, left_projected, true, context)? == intersect);
                    }
                    Ok(())
                } else {
                    self.seen.distinct(&batch, left_projected, bits, context, self.runtime.child(0)?.schema(), |hash, key| {
                        Ok(built.matches_key(hash, key, false, context)? == intersect)
                    })
                }
            })?;
            if !selection.is_empty() { return batch.select_predicate(&selection, memory).map(Some); }
        }
        Ok(None)
    }
}

pub struct BatchUnnest {
    input: BoxBatchCursor,
    position: Option<usize>,
    expr: Expr,
    schema: Schema,
    projected: bool,
    ordinality: Option<String>,
    outer: bool,
    execution: ExpressionExecution,
}

impl BatchUnnest {
    pub fn new(input: BoxBatchCursor, expr: Expr, schema: Schema, projected: bool,
        ordinality: Option<String>, outer: bool, execution: ExpressionExecution,
    ) -> Self {
        let position = match &expr { Expr::Column { id, .. } => schema.position(*id), _ => None };
        Self { input, position, expr, schema, projected, ordinality, outer, execution }
    }
}

#[async_trait]
impl BatchCursor for BatchUnnest {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let context = Arc::clone(&self.execution.context);
        while let Some(batch) = poll_nested_batch(self.input.as_mut()).await? {
            let ordinality = self.ordinality.as_deref();
            let output = if let Some(position) = self.position {
                crate::unnest::expand_list(&batch, position, ordinality, self.outer, context.as_ref())?
            } else if matches!(self.expr, Expr::List(_)) {
                let (column, owner) = match crate::expressions::lists::numeric_constructor(&self.expr, &self.schema, &batch, &self.execution).await? {
                    Some(column) => column,
                    None => self.execution.eval_expr_column(&self.expr, &self.schema, &batch)?,
                };
                let expanded = crate::unnest::expand_list_column(&batch, (&column, &owner), ordinality, self.outer, context.as_ref())?;
                Some(expanded.ok_or_else(|| rtdb_value::error::Anomaly::from_code(crate::errors::LIST_RESULT, "An Arrow list constructor produced an unreadable list"))?)
            } else {
                None
            };
            if let Some(output) = output {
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
    async fn expand_expression(&mut self, batch: &ColumnBatch) -> Result<Option<ColumnBatch>> {
        use {
            crate::{expressions::BatchRow, list::batch_from_packed_list},
            rtdb_columnar::{UnnestRows, pack_evaluated_column, size_error},
            rtdb_eval::parameters::OverlayValue,
            rtdb_value::{error::Anomaly, value::Value},
        };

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
            let input = BatchRow { batch, row, admit_dates: self.projected };
            let child = match self.execution.evaluate_list_capture(
                &evaluation, &invocation, rtdb_eval::ExpressionRow::Borrowed(&input),
            )? {
                OverlayValue::Arrow(binding) => {
                    let span = binding.list_cell().and_then(|(cell, backing)| {
                        cell.sequence_range().map(|(field, array, rows)| (field, array, rows, backing))
                    });
                    if let Some((field, array, rows, backing)) = span.filter(|(_, _, rows, _)| !rows.is_empty()) {
                        let bytes = field.size().checked_add(512).ok_or_else(size_error)?;
                        let reservation = memory.reserve(bytes)?;
                        Some(batch_from_packed_list(array.slice(rows.start, rows.len()), Arc::new(field.clone()), reservation, Some(Arc::clone(backing)))?)
                    } else {
                        None
                    }
                }
                OverlayValue::Scalar(value) => {
                    let elements = match value {
                        Value::Null | Value::Undefined => Vec::new(),
                        Value::List(items) | Value::FixedSizeList(items) => items.into_values(),
                        Value::Set(items) => items,
                        _ => return Err(Anomaly::from_code(rtdb_lang::errors::FUNCTION_TYPE_MISMATCH, "UNNEST requires a list or set value")),
                    };
                    if elements.is_empty() {
                        None
                    } else {
                        let (column, custody) = pack_evaluated_column(&elements, memory)?;
                        let mut child = ColumnBatch::settled(Vec::new(), elements.len(), memory.reserve(256)?)?;
                        child.append_column(column, custody, memory)?;
                        Some(child)
                    }
                }
            };
            let Some(child) = child else {
                if self.outer { runs.push(row, None, self.ordinality.is_some(), memory)?; }
                continue;
            };
            runs.push(row, Some((children.len() + 1, 0..child.len)), self.ordinality.is_some(), memory)?;
            if children.len() == children.capacity() {
                let capacity = children.capacity().checked_mul(2).ok_or_else(too_large)?.max(1);
                let bytes = capacity.checked_mul(std::mem::size_of::<ColumnBatch>())
                    .and_then(|bytes| bytes.checked_add(256)).ok_or_else(too_large)?;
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
