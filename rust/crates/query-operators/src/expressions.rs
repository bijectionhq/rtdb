//! Column-at-a-time expression evaluation for filters and projections, backed by `rtdb_eval::{Program, ProgramRun}`.
use crate::unnest::FilteredUnnestCounts;
#[cfg(test)]
mod calendar_tests;
pub mod lists;
#[cfg(test)]
mod range_tests;
#[cfg(test)]
mod periods_tests;

use std::{marker::PhantomData, sync::Arc};

use arrow_array::{BooleanArray, builder::Float64Builder};
use arrow_buffer::BooleanBufferBuilder;
use rtdb_budget::{
    memory::{MemoryBudget, MemoryReservation},
    runtime::HostClock,
};
use rtdb_eval::Program;
use rtdb_plan::{Expr, NamedExpr, Schema};
use rtdb_query_columnar::{
    BatchCursor, BoxBatchCursor, Column, ColumnBatch, PredicateSelection, UnnestRows,
    expression_value, finish_expression_page, observed_scalar_column, poll_nested_batch,
    projection_page_bytes, scalar_result, size_error,
};
use rtdb_value::{error::Result, value::Value};

use crate::expression_execution::ExpressionExecution;
use crate::invalid;
use crate::trace::{OperatorCounter, OperatorObservation, discarding_operator_observation};
#[cfg(test)]
use fixtures::fixture_context;
#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
mod group_projection_tests;

/// Filters batches using bound `rtdb_eval::Program` stages.
pub struct BatchFilter {
    input: BoxBatchCursor,
    schema: Arc<rtdb_plan::Schema>,
    stages: Arc<[rtdb_plan::Expr]>,
    compiled: Arc<[Option<Program>]>,
    admissions: Option<Arc<[crate::Admission]>>,
    execution: ExpressionExecution,
    stage_analysis: Option<FilterStageAnalysis>,
    observation: Arc<dyn OperatorObservation>,
    #[cfg(test)]
    scalar_fallbacks: Option<u64>,
    conjunction: bool,
}

struct FilterStageAnalysis {
    stages: Vec<Option<Arc<dyn OperatorObservation>>>,
    clock: &'static dyn HostClock,
}

impl BatchFilter {
    pub fn new(
        input: BoxBatchCursor,
        schema: rtdb_plan::Schema,
        predicate: rtdb_plan::Expr,
        execution: ExpressionExecution,
    ) -> Self {
        let compiled: Arc<[Option<Program>]> =
            Arc::from([Program::bind_builtin(&predicate, &schema).ok()]);
        #[cfg(test)]
        let scalar_fallbacks = execution.context.observes_operators().then_some(0);
        Self {
            input,
            schema: Arc::new(schema),
            stages: vec![predicate].into(),
            compiled,
            admissions: None,
            execution,
            stage_analysis: None,
            observation: discarding_operator_observation(),
            #[cfg(test)]
            scalar_fallbacks,
            conjunction: false,
        }
    }

    /// Applies a compiled plan's predicates, sharing their bound programs and admissions across runs.
    pub fn admitted(
        input: BoxBatchCursor,
        predicates: &crate::Predicates,
        execution: ExpressionExecution,
    ) -> Self {
        #[cfg(test)]
        let scalar_fallbacks = execution.context.observes_operators().then_some(0);
        Self {
            input,
            schema: Arc::clone(&predicates.schema),
            stages: Arc::clone(&predicates.stages),
            compiled: Arc::clone(&predicates.compiled),
            admissions: Some(Arc::clone(&predicates.admissions)),
            execution,
            stage_analysis: None,
            observation: discarding_operator_observation(),
            #[cfg(test)]
            scalar_fallbacks,
            conjunction: predicates.conjunction,
        }
    }

    pub fn observing(mut self, observation: Arc<dyn OperatorObservation>) -> Self {
        observation.add_counter(OperatorCounter::PredicateScalarFallbacks, 0);
        self.observation = observation;
        self
    }

    /// Measures each stage, innermost first, as the filter it was fused from; `None` leaves a stage to its operator's wrapper.
    pub fn observing_stages(
        mut self,
        stages: Vec<Option<Arc<dyn OperatorObservation>>>,
        clock: &'static dyn HostClock,
    ) -> Self {
        debug_assert_eq!(stages.len(), self.stages.len());
        if stages.iter().any(Option::is_some) {
            self.stage_analysis = Some(FilterStageAnalysis { stages, clock });
        }
        self
    }

    fn observe_stages(
        &self,
        from: usize,
        to: usize,
        started: Option<std::time::Instant>,
        rows: Option<usize>,
    ) -> Result<()> {
        let (Some(analysis), Some(started)) = (&self.stage_analysis, started) else {
            return Ok(());
        };
        let Some(nodes) = analysis.stages.get(from..to.min(analysis.stages.len())) else {
            return Ok(());
        };
        let elapsed = analysis.clock.steady_now().saturating_duration_since(started);
        for node in nodes.iter().flatten() {
            node.observe_stage(elapsed, rows)?;
        }
        Ok(())
    }

    fn prepare_unreached(&self, from: usize) -> Result<()> {
        for (index, stage) in self.stages.iter().enumerate().skip(from) {
            let admission = self.admissions.as_ref().map(|admissions| &admissions[index]);
            if admission.is_some_and(crate::Admission::admitted) {
                continue;
            }
            let metadata = self.execution.scope()?;
            self.execution.prepare_expression(stage, &self.schema, &metadata)?;
            if let Some(admission) = admission {
                admission.admit();
            }
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl BatchCursor for BatchFilter {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        let stages = self.stages.len();
        'batches: loop {
            let started = self.stage_analysis.as_ref().map(|analysis| analysis.clock.steady_now());
            let Some(mut batch) = poll_nested_batch(self.input.as_mut()).await? else {
                self.observe_stages(0, stages, started, None)?;
                return Ok(None);
            };
            for (index, predicate) in self.stages.iter().enumerate() {
                let admission = self.admissions.as_ref().map(|admissions| &admissions[index]);
                let mut fallbacks = 0u64;
                let selection = admitted_predicate_selection_counted(
                    &batch,
                    predicate,
                    &self.schema,
                    &self.execution,
                    self.compiled[index].as_ref(),
                    admission,
                    Some(&mut fallbacks),
                )
                .await?;
                if fallbacks != 0 {
                    self.observation
                        .add_counter(OperatorCounter::PredicateScalarFallbacks, fallbacks);
                    #[cfg(test)]
                    if let Some(count) = &mut self.scalar_fallbacks {
                        *count = count.saturating_add(fallbacks);
                    }
                }
                if selection.count() == 0 {
                    if self.conjunction {
                        self.prepare_unreached(index + 1)?;
                    }
                    self.observe_stages(index, stages, started, None)?;
                    continue 'batches;
                }
                batch = batch.select_predicate(&selection, self.execution.context.memory())?;
                self.observe_stages(index, index + 1, started, Some(batch.len))?;
            }
            return Ok(Some(batch));
        }
    }

    fn remaining(&self) -> Option<rtdb_value::order::OrderBound> {
        self.input.remaining()
    }
}

/// The rows `predicate` holds at, evaluated via `rtdb_eval::Program`.
pub fn typed_predicate_mask(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
) -> Result<Option<Vec<bool>>> {
    let Ok(program) = Program::bind_builtin(predicate, schema) else {
        return Ok(None);
    };
    let truth = execution.eval_program_truth(&program, batch)?;
    Ok(Some(truth.into_iter().map(|value| value == Some(true)).collect()))
}

pub async fn predicate_selection(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
) -> Result<PredicateSelection> {
    let compiled = Program::bind_builtin(predicate, schema).ok();
    admitted_predicate_selection(batch, predicate, schema, execution, compiled.as_ref(), None).await
}

/// Evaluates `predicate` over `batch`, using `compiled`'s bound [`Program`] when available.
pub async fn admitted_predicate_selection(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
    compiled: Option<&Program>,
    admission: Option<&crate::Admission>,
) -> Result<PredicateSelection> {
    admitted_predicate_selection_counted(batch, predicate, schema, execution, compiled, admission, None).await
}

async fn admitted_predicate_selection_counted(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
    compiled: Option<&Program>,
    _admission: Option<&crate::Admission>,
    scalar_fallbacks: Option<&mut u64>,
) -> Result<PredicateSelection> {
    execution.context.check_cancelled()?;
    if let Some(program) = compiled {
        return execution.eval_program_selection(program, batch);
    }
    let memory = execution.context.memory();
    let metadata = execution.scope()?;
    let invocation = execution.prepare_expression(predicate, schema, &metadata)?;
    let scope = execution.scope()?;
    let reservation = memory.reserve(PredicateSelection::bitmap_bound(batch.len))?;
    let mut mask = BooleanBufferBuilder::new(batch.len);
    let mut count = 0;
    if let Some(fallbacks) = scalar_fallbacks && batch.len != 0 {
        *fallbacks = fallbacks.saturating_add(1);
    }
    for row in 0..batch.len {
        let input = BatchRow { batch, row, admit_dates: false };
        let value = execution
            .evaluate_invocation_row(&scope, &invocation, rtdb_expr::ExpressionRow::Borrowed(&input))
            .await?;
        let keep = rtdb_expr::is_true(&value)?;
        mask.append(keep);
        count += usize::from(keep);
        scope.reset()?;
    }
    PredicateSelection::settled(BooleanArray::new(mask.finish(), None), count, reservation)
}

pub struct ArrowPredicate<'a> {
    _marker: PhantomData<&'a ()>,
    program: Program,
    _reservation: Arc<MemoryReservation>,
}

impl<'a> ArrowPredicate<'a> {
    pub fn bind(
        expression: &'a rtdb_plan::Expr,
        schema: &'a rtdb_plan::Schema,
        memory: &Arc<MemoryBudget>,
    ) -> Option<Self> {
        let bytes = rtdb_plan::expression_allocation_bound(expression)
            .ok()?
            .checked_mul(4)?
            .checked_add(256)?;
        let mut reservation = memory.try_reserve(bytes)?;
        let program = Program::bind_builtin(expression, schema).ok()?;
        let retained = program.retained_bytes().ok()?.checked_add(256)?;
        Arc::get_mut(&mut reservation)?.shrink_to(retained).ok()?;
        Some(Self {
            _marker: PhantomData,
            program,
            _reservation: reservation,
        })
    }

    /// Three-valued SQL truth for every row in `batch`.
    pub fn truth(
        &self,
        batch: &ColumnBatch,
        execution: &ExpressionExecution,
    ) -> Result<Option<(Vec<Option<bool>>, Arc<MemoryReservation>)>> {
        execution.context.check_cancelled()?;
        let reservation = execution.context.memory().reserve(
            batch
                .len
                .checked_mul(size_of::<Option<bool>>())
                .and_then(|bytes| bytes.checked_add(256))
                .ok_or_else(size_error)?,
        )?;
        let truths = execution.eval_program_truth(&self.program, batch)?;
        Ok(Some((truths, reservation)))
    }
}

pub struct BatchRow<'a> {
    pub batch: &'a ColumnBatch,
    pub row: usize,
    pub admit_dates: bool,
}

impl rtdb_expr::RowInput for BatchRow<'_> {
    fn arrow_cell(&self, index: usize) -> Option<rtdb_columnar::ArrowCell<'_>> {
        self.batch.columns.get(index)?.expression_cell(self.row)
    }

    fn arrow_backing(&self, index: usize) -> Option<&Arc<MemoryReservation>> {
        let column = self.batch.columns.get(index)?;
        Some(column.funded_arrow_cell(self.row, self.batch.column_reservation(index))??.owner)
    }

    fn value(
        &self,
        index: usize,
        allocation: Option<&rtdb_budget::allocation::AllocationScope>,
    ) -> Result<Option<Value>> {
        self.batch
            .columns
            .get(index)
            .map(|column| expression_value(column, self.row, self.admit_dates, allocation))
            .transpose()
    }
}

/// Evaluates a projection's expressions over incoming batches using bound `rtdb_eval::Program`s.
pub struct BatchExpressions {
    input: BoxBatchCursor,
    schema: Arc<rtdb_plan::Schema>,
    expressions: Arc<[rtdb_plan::Expr]>,
    cosine: Option<Vec<Option<crate::cosine::Projection>>>,
    programs: Arc<[Option<Program>]>,
    execution: ExpressionExecution,
    validate_input: bool,
    observation: Arc<dyn OperatorObservation>,
    scalar_fallbacks: Option<u64>,
}

impl BatchExpressions {
    pub fn new(
        input: BoxBatchCursor,
        schema: rtdb_plan::Schema,
        expressions: Vec<rtdb_plan::Expr>,
        execution: ExpressionExecution,
    ) -> Self {
        let expressions: Arc<[rtdb_plan::Expr]> = expressions.into();
        let programs = expressions
            .iter()
            .map(|expr| Program::bind_builtin(expr, &schema).ok())
            .collect();
        let scalar_fallbacks = execution.context.observes_operators().then_some(0);
        Self {
            input,
            schema: Arc::new(schema),
            expressions,
            cosine: None,
            programs,
            execution,
            validate_input: false,
            observation: discarding_operator_observation(),
            scalar_fallbacks,
        }
    }

    /// Computes a compiled plan's projections, sharing their bound programs across runs.
    pub fn admitted(
        input: BoxBatchCursor,
        projections: &crate::Projections,
        execution: ExpressionExecution,
    ) -> Self {
        let scalar_fallbacks = execution.context.observes_operators().then_some(0);
        Self {
            input,
            schema: Arc::clone(&projections.schema),
            expressions: Arc::clone(&projections.expressions),
            cosine: None,
            programs: Arc::clone(&projections.programs),
            execution,
            validate_input: false,
            observation: discarding_operator_observation(),
            scalar_fallbacks,
        }
    }

    pub fn observing(mut self, observation: Arc<dyn OperatorObservation>) -> Self {
        observation.add_counter(OperatorCounter::ProjectionScalarFallbacks, 0);
        self.observation = observation;
        self
    }

    pub fn validating_input(mut self, validate: bool) -> Self {
        self.validate_input = validate;
        self
    }
}

#[async_trait::async_trait]
impl BatchCursor for BatchExpressions {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        rtdb_effects::consume_budget().await;
        let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else {
            return Ok(None);
        };
        self.execution.context.check_cancelled()?;
        let mut validated = self.validate_input;
        if validated {
            batch.validate_readable(self.execution.context.as_ref())?;
        }
        if self.cosine.is_none() && batch.len != 0 {
            self.cosine = Some(
                self.expressions
                    .iter()
                    .map(|expr| {
                        crate::cosine::Projection::bind(
                            expr,
                            &self.schema,
                            &self.execution.parameters,
                            self.execution.context.memory(),
                        )
                    })
                    .collect::<Result<_>>()?,
            );
        }
        let memory = self.execution.context.memory();
        let width = self.expressions.len();
        let base = projection_page_bytes(width)?;
        let mut reservation = memory.reserve(base)?;
        let _owner_slots = memory.reserve(
            width
                .checked_mul(size_of::<Option<Arc<MemoryReservation>>>())
                .ok_or_else(size_error)?,
        )?;
        let mut owners = vec![None; width];
        let mut columns = Vec::with_capacity(width);
        for (index, expression) in self.expressions.iter().enumerate() {
            if let Some(projection) = self.cosine.as_ref().and_then(|items| items[index].as_ref()) {
                let bytes = batch
                    .len
                    .checked_mul(9)
                    .and_then(|bytes| bytes.checked_add(512))
                    .ok_or_else(size_error)?;
                if let Ok(mut scratch) = self.execution.context.memory().reserve(bytes)
                    && let Some(column) = projection.column(&batch)
                {
                    let charge = Arc::get_mut(&mut scratch)
                        .expect("Cosine projection owns its reservation");
                    let retained = column.retained_bytes()?;
                    if retained <= charge.bytes() {
                        charge.shrink_to(retained)?;
                    } else {
                        charge.grow_to(retained)?;
                    }
                    let lease = Arc::get_mut(&mut reservation)
                        .expect("Batch projection owns its reservation");
                    lease.absorb(charge)?;
                    columns.push(column);
                    continue;
                }
            }
            if let Some(program) = self.programs[index].as_ref() {
                let (column, owner) = self.execution.eval_program_column(program, &batch)?;
                columns.push(column);
                owners[index] = Some(owner);
                continue;
            }
            if !validated {
                batch.validate_readable(self.execution.context.as_ref())?;
                validated = true;
            }
            let metadata = self.execution.scope()?;
            let invocation = self.execution.prepare_expression(expression, &self.schema, &metadata)?;
            let scope = self.execution.scope()?;
            let lease = Arc::get_mut(&mut reservation)
                .ok_or_else(|| invalid("column-size", "A column page's charge is shared"))?;
            let retained = lease.bytes();
            let value_slots = batch
                .len
                .checked_mul(std::mem::size_of::<Value>())
                .ok_or_else(size_error)?;
            let primitive_bound = batch
                .len
                .checked_mul(9)
                .and_then(|bytes| bytes.checked_add(512))
                .ok_or_else(size_error)?;
            if batch.len != 0 {
                self.observation
                    .add_counter(OperatorCounter::ProjectionScalarFallbacks, 1);
                if let Some(fallbacks) = &mut self.scalar_fallbacks {
                    *fallbacks = fallbacks.saturating_add(1);
                }
            }
            if crate::cosine::has_score_output(expression, primitive_bound <= value_slots)
                && let Some(column) =
                    evaluate_score_column(&batch, &self.execution, &invocation, &scope, lease, primitive_bound).await?
            {
                columns.push(column);
                continue;
            }
            lease.grow_to(retained.checked_add(value_slots).ok_or_else(size_error)?)?;
            let mut values = Vec::with_capacity(batch.len);
            for row in 0..batch.len {
                let input = BatchRow { batch: &batch, row, admit_dates: false };
                let input = rtdb_expr::ExpressionRow::Borrowed(&input);
                let value = self
                    .execution
                    .evaluate_invocation_row(&scope, &invocation, input)
                    .await?;
                grow_projection_row(lease, value.retained_bytes()?)?;
                values.push(value);
                scope.reset()?;
            }
            if let Some((column, scratch)) = scalar_result(&values, self.execution.context.memory())? {
                let bytes = retained
                    .checked_add(column.retained_bytes()?)
                    .ok_or_else(size_error)?;
                let admission = if bytes <= lease.bytes() {
                    Ok(())
                } else {
                    lease.grow_to(bytes)
                };
                match admission {
                    Ok(()) => {
                        drop(values);
                        lease.shrink_to(bytes)?;
                        drop(scratch);
                        columns.push(column);
                    }
                    Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => {
                        columns.push(Column::Values(values));
                    }
                    Err(error) => return Err(error),
                }
            } else {
                columns.push(Column::Values(values));
            }
        }
        let len = batch.len;
        drop(batch);
        finish_expression_page(columns, owners, len, base, reservation, memory).map(Some)
    }
}

fn grow_projection_row(lease: &mut MemoryReservation, bytes: usize) -> Result<()> {
    lease.grow_to(lease.bytes().checked_add(bytes).ok_or_else(size_error)?)
}

async fn evaluate_score_column(
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    invocation: &rtdb_expr::ExpressionInvocation<'_>,
    scope: &rtdb_budget::allocation::AllocationScope,
    lease: &mut MemoryReservation,
    bound: usize,
) -> Result<Option<Column>> {
    let retained = lease.bytes();
    match lease.grow_to(retained.checked_add(bound).ok_or_else(size_error)?) {
        Ok(()) => (),
        Err(error) if error.is(rtdb_value::error::AnomalyKind::ResourceExhausted) => return Ok(None),
        Err(error) => return Err(error),
    }

    let mut scores = Float64Builder::with_capacity(batch.len);
    for row in 0..batch.len {
        let input = BatchRow { batch, row, admit_dates: false };
        match execution
            .evaluate_invocation_row(scope, invocation, rtdb_expr::ExpressionRow::Borrowed(&input))
            .await?
        {
            Value::F64(score) => scores.append_value(score),
            Value::Null => scores.append_null(),
            _ => {
                return Err(rtdb_value::error::Anomaly::fault(
                    "rtdb.query/cosine-result",
                    "Cosine projection produced a value other than a score or null",
                ));
            }
        }
        scope.reset()?;
    }

    let column = observed_scalar_column(scores.finish())?;
    settle_primitive_column(&column, lease, retained)?;
    Ok(Some(column))
}

fn settle_primitive_column(
    column: &Column,
    lease: &mut MemoryReservation,
    retained: usize,
) -> Result<()> {
    let bytes = retained
        .checked_add(column.retained_bytes()?)
        .ok_or_else(size_error)?;
    if bytes <= lease.bytes() {
        lease.shrink_to(bytes)
    } else {
        lease.grow_to(bytes)
    }
}

const FILTERED_UNNEST_CANDIDATE_ROWS: usize = 1024;

pub async fn expand_filtered_list(
    batch: &ColumnBatch,
    position: usize,
    schema: &rtdb_plan::Schema,
    predicate: &rtdb_plan::Expr,
    ordinality: Option<&str>,
    execution: &ExpressionExecution,
) -> Result<Option<(ColumnBatch, FilteredUnnestCounts)>> {
    let context = execution.context.as_ref();
    let expected = &schema.fields()[position].data_type;
    let Some(expansion) = crate::unnest::list_expansion(batch, position, expected, context)? else {
        return Ok(None);
    };
    let candidates = &expansion.runs;
    let candidate_count = candidates.len();
    let mut counts = FilteredUnnestCounts {
        candidates: candidate_count as u64,
        survivors: 0,
    };
    let mut survivors = UnnestRows::new(context.memory())?;
    if candidate_count != 0 {
        let compiled = Program::bind_builtin(predicate, schema).ok();
        for start in (0..candidate_count).step_by(FILTERED_UNNEST_CANDIDATE_ROWS) {
            context.check_cancelled()?;
            let window = if candidate_count <= FILTERED_UNNEST_CANDIDATE_ROWS {
                Arc::clone(candidates)
            } else {
                let end = start + (candidate_count - start).min(FILTERED_UNNEST_CANDIDATE_ROWS);
                candidates.candidate_window(start..end, context.memory())?
            };
            let window_batch =
                crate::unnest::finish_filtered_unnest(batch, &expansion, &window, ordinality, context)?;
            let selection = admitted_predicate_selection(
                &window_batch,
                predicate,
                schema,
                execution,
                compiled.as_ref(),
                None,
            )
            .await?;
            counts.survivors += selection.count() as u64;
            if selection.count() == candidate_count && candidates.group_count() == batch.len {
                return Ok(Some((window_batch, counts)));
            }
            survivors.append_survivors(&window, &selection, context)?;
        }
    }
    survivors.fill_unmatched_until(batch.len, context)?;
    let output = crate::unnest::finish_filtered_unnest(
        batch,
        &expansion,
        &Arc::new(survivors),
        ordinality,
        context,
    )?;
    Ok(Some((output, counts)))
}

pub fn retain_batch_state(
    input: BoxBatchCursor,
    reservation: Arc<MemoryReservation>,
) -> BoxBatchCursor {
    Box::new(RetainedBatchState {
        input,
        _reservation: reservation,
    })
}

/// Retains the reservation while spending cooperative budget per batch.
struct RetainedBatchState {
    input: BoxBatchCursor,
    _reservation: Arc<MemoryReservation>,
}

#[async_trait::async_trait]
impl BatchCursor for RetainedBatchState {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        rtdb_effects::consume_budget().await;
        self.input.next_batch().await
    }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.input.skip_complete_pages(rows)
    }
}

pub fn project_group_keys(
    input: rtdb_query_columnar::BoxBatchCursor,
    schema: Schema,
    groups: &[NamedExpr],
    execution: &ExpressionExecution,
) -> Result<(rtdb_query_columnar::BoxBatchCursor, Schema, Vec<NamedExpr>)> {
    let mut fields = schema.fields().to_vec();
    let mut expressions = fields.iter().map(rtdb_plan::Field::expression).collect::<Vec<_>>();
    let mut binder = rtdb_plan::Binder::after(&schema)?;
    let scope = execution.scope()?;
    let mut project = |expression: &mut Expr| -> Result<()> {
        if matches!(expression, Expr::Column { .. }) {
            return Ok(());
        }
        let ty = execution.expression_type(&scope, expression, &schema)?;
        let field = binder.field("_aggregate_input", None, ty)?;
        expressions.push(std::mem::replace(expression, field.expression()));
        fields.push(field);
        Ok(())
    };
    let mut groups = groups.to_vec();
    for group in &mut groups {
        project(&mut group.expr)?;
    }
    if fields.len() == schema.len() {
        return Ok((input, schema, groups));
    }
    let output = Schema::new(fields)?;
    let scalar_fallback = !expressions.iter().all(rtdb_eval::is_compute_expr);
    let input = BatchExpressions::new(input, schema, expressions, execution.clone())
        .validating_input(scalar_fallback);
    Ok((Box::new(input), output, groups))
}

pub fn aggregate_selection(
    execution: &ExpressionExecution,
    batch: &ColumnBatch,
    filter: &Expr,
    schema: &rtdb_plan::Schema,
    _scope: &rtdb_budget::allocation::AllocationScope,
) -> Result<Option<PredicateSelection>> {
    let Ok(program) = Program::bind_builtin(filter, schema) else {
        return Ok(None);
    };
    execution.eval_program_selection(&program, batch).map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BooleanArray, Int64Array};
    use arrow_buffer::{BooleanBuffer, NullBuffer};
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_eval::parameters::BoundParameters;
    use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema, UnaryOp};
    use rtdb_query_columnar::SelectedColumn;
    use rtdb_value::{
        logical::{LogicalType, ScalarType},
        timestamp::Timestamp,
    };

    use fixtures::fixture_context;

    #[test]
    fn a_boolean_predicate_selection_keeps_only_valid_true_bits() {
        let memory = MemoryBudget::new(1 << 20);
        let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
        let execution = ExpressionExecution {
            context,
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: crate::expression_execution::OuterRows::empty(&memory).unwrap(),
        };
        let logical = LogicalType::Scalar(ScalarType::Bool).maybe();
        let field = Field {
            id: ColumnId(0),
            name: "predicate".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: logical.clone(),
        };
        let column = field.expression();
        let schema = Schema::new(vec![field]).unwrap();
        let bits = [true, true, false, true].into_iter().collect::<BooleanBuffer>();
        let valid = [true, false, true, true].into_iter().collect::<BooleanBuffer>();
        let batch = ColumnBatch::settled(
            vec![Column::Arrow {
                array: Arc::new(BooleanArray::new(bits, Some(NullBuffer::new(valid)))),
                field: Arc::new(ArrowField::new("predicate", DataType::Boolean, true)),
                logical: Some(logical),
            }],
            4,
            memory.reserve(0).unwrap(),
        )
        .unwrap();
        for (predicate, expected) in [
            (column.clone(), [true, false, false, true]),
            (Expr::unary(UnaryOp::Not, column), [false, false, true, false]),
        ] {
            let program = Program::bind_builtin(&predicate, &schema).unwrap();
            let selection = execution.eval_program_selection(&program, &batch).unwrap();
            let actual: [bool; 4] = std::array::from_fn(|row| selection.contains(row));
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn an_integer_column_compared_with_a_constant_keeps_nulls_unknown_either_way_round() {
        let memory = MemoryBudget::new(1 << 18);
        let ty = LogicalType::Scalar(ScalarType::I64).maybe();
        let field = Arc::new(rtdb_columnar::to_field("n", &ty).unwrap());
        let array: ArrayRef = Arc::new(Int64Array::from(vec![Some(1), None, Some(5), Some(9)]));
        let batch = ColumnBatch::settled(
            vec![Column::Arrow {
                field,
                array,
                logical: Some(ty.clone()),
            }],
            4,
            memory.reserve(0).unwrap(),
        )
        .unwrap();
        let schema = Schema::new(vec![Field {
            id: ColumnId(0),
            name: "n".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: ty,
        }])
        .unwrap();
        let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
        let execution = ExpressionExecution {
            context,
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: crate::expression_execution::OuterRows::empty(&memory).unwrap(),
        };
        let column = schema.fields()[0].expression();
        let five = Expr::Literal(Value::I64(5));
        for (predicate, expected) in [
            (Expr::binary(BinaryOp::GtEq, column.clone(), five.clone()), [Some(false), None, Some(true), Some(true)]),
            (Expr::binary(BinaryOp::Lt, five.clone(), column.clone()), [Some(false), None, Some(false), Some(true)]),
            (Expr::binary(BinaryOp::Eq, column.clone(), five.clone()), [Some(false), None, Some(true), Some(false)]),
            (Expr::binary(BinaryOp::NotEq, five, column), [Some(true), None, Some(false), Some(true)]),
        ] {
            let bound = ArrowPredicate::bind(&predicate, &schema, &memory).unwrap();
            let (truths, _charge) = bound.truth(&batch, &execution).unwrap().unwrap();
            assert_eq!(truths, expected, "{predicate:?}");
        }
    }

    #[test]
    fn batch_validation_checks_later_cells_and_only_the_selected_source_positions() {
        let memory = MemoryBudget::new(1 << 20);
        let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));

        let logical = LogicalType::Scalar(ScalarType::Uri);
        let field = Arc::new(rtdb_columnar::to_field("uri", &logical).unwrap());
        let array: ArrayRef = Arc::new(arrow_array::StringArray::from(vec!["https://xtdb.com", "not a URI"]));
        let arrow = ColumnBatch::settled(
            vec![Column::Arrow {
                array: Arc::clone(&array),
                field: Arc::clone(&field),
                logical: Some(logical.clone()),
            }],
            2,
            memory.reserve(0).unwrap(),
        )
        .unwrap();
        let expected = arrow.columns[0].validate_readable_cell(1, &memory).unwrap_err();
        assert_eq!(arrow.validate_readable(context.as_ref()).unwrap_err(), expected);

        let selected = |cells: Vec<(usize, usize)>| {
            let len = cells.len();
            let column = SelectedColumn::new(
                vec![Some((Arc::clone(&array), Arc::clone(&field), Some(logical.clone()), None)), None],
                Arc::new(cells),
            );
            ColumnBatch::settled(vec![Column::Selected(column)], len, memory.reserve(0).unwrap()).unwrap()
        };
        selected(vec![(1, 0), (0, 0), (0, 0)]).validate_readable(context.as_ref()).unwrap();
        assert_eq!(
            selected(vec![(0, 0), (0, 1)]).validate_readable(context.as_ref()).unwrap_err(),
            expected
        );
    }
}

#[cfg(test)]
mod project_page_tests;
