//! Column-at-a-time expression evaluation for filters and projections, backed by `rtdb_eval::{Program, ProgramRun}`.
use super::unnest::FilteredUnnestCounts;
#[cfg(test)]
mod calendar_tests;
pub mod lists;
#[cfg(test)]
mod range_tests;
#[cfg(test)]
mod periods_tests;

use std::{collections::VecDeque, mem::size_of, sync::Arc};

use arrow_array::{Array, ArrayRef, StructArray, make_array};
use arrow_buffer::NullBuffer;
use arrow_schema::DataType;

use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use bijection_effects::{Monotonic, Tick};
use rtdb_eval::{LoweredNode, Program, ProgramNode, RowInput};
use rtdb_plan::{Expr, NamedExpr, Schema};
use rtdb_columnar::{
    BatchCursor, BoxBatchCursor, Column, ColumnBatch, PredicateSelection, UnnestRows,
    expression_value, poll_nested_batch, projection_page_bytes, size_error,
};
use {rtdb_value::error::{Anomaly, Result}, rtdb_storage_encoding::{logical::LogicalType, value::Value}};

use super::expression_execution::ExpressionExecution;
use super::batch_shape::{ProjectionOrder, projection_order};
use super::morsel::MorselConfig;
use super::trace::OperatorObservation;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expressions_step;
use expressions_step as step;
#[cfg(test)]
use fixtures::fixture_context;
#[cfg(test)]
pub(crate) mod fixtures;
#[cfg(test)]
mod group_projection_tests;

/// Filters batches using bound `rtdb_eval::Program` stages.
pub struct BatchFilter {
    input: BoxBatchCursor,
    compiled: Arc<[Program]>,
    execution: ExpressionExecution,
    morsel_config: MorselConfig,
    pending: VecDeque<ColumnBatch>,
    pending_reservation: Option<Arc<MemoryReservation>>,
    stage_analysis: Option<FilterStageAnalysis>,
}

struct FilterStageAnalysis {
    stages: Vec<Option<Arc<dyn OperatorObservation>>>,
    monotonic: Arc<dyn Monotonic>,
}

impl BatchFilter {
    pub fn new(
        input: BoxBatchCursor,
        schema: rtdb_plan::Schema,
        predicate: rtdb_plan::Expr,
        execution: ExpressionExecution,
    ) -> Result<Self> {
        let compiled: Arc<[Program]> = Arc::from([Program::bind_builtin(&predicate, &schema)?]);
        let morsel_config = execution.context.morsel_config();
        Ok(Self {
            input,
            compiled,
            execution,
            morsel_config,
            pending: VecDeque::new(),
            pending_reservation: None,
            stage_analysis: None,
        })
    }

    /// Applies a compiled plan's predicates, sharing their bound programs across runs.
    pub fn admitted(
        input: BoxBatchCursor,
        predicates: &super::Predicates,
        execution: ExpressionExecution,
    ) -> Self {
        let morsel_config = execution.context.morsel_config();
        Self {
            input,
            compiled: Arc::clone(&predicates.compiled),
            execution,
            morsel_config,
            pending: VecDeque::new(),
            pending_reservation: None,
            stage_analysis: None,
        }
    }

    /// Overrides the morsel-driven intra-query parallelism configuration for this filter.
    #[cfg(test)]
    pub fn with_morsel_config(mut self, config: MorselConfig) -> Self {
        self.morsel_config = config;
        self
    }

    /// Measures each stage, innermost first, as the filter it was fused from; `None` leaves a stage to its operator's wrapper.
    pub fn observing_stages(
        mut self,
        stages: Vec<Option<Arc<dyn OperatorObservation>>>,
        monotonic: Arc<dyn Monotonic>,
    ) -> Self {
        debug_assert_eq!(stages.len(), self.compiled.len());
        if stages.iter().any(Option::is_some) {
            self.stage_analysis = Some(FilterStageAnalysis { stages, monotonic });
        }
        self
    }

    fn observe_stages(
        &self,
        from: usize,
        to: usize,
        started: Option<Tick>,
        rows: Option<usize>,
    ) -> Result<()> {
        let (Some(analysis), Some(started)) = (&self.stage_analysis, started) else {
            return Ok(());
        };
        let Some((from, to)) = step::stage_span(from, to, analysis.stages.len()) else {
            return Ok(());
        };
        let elapsed = analysis.monotonic.now().saturating_duration_since(started);
        for node in analysis.stages.iter().take(to).skip(from).flatten() {
            node.observe_stage(elapsed, rows)?;
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl BatchCursor for BatchFilter {
    async fn next_batch(&mut self) -> Result<Option<ColumnBatch>> {
        if let Some(batch) = self.take_pending()? {
            return Ok(Some(batch));
        }
        loop {
            self.execution.context.check_cancelled()?;
            let started = self.stage_analysis.as_ref().map(|analysis| analysis.monotonic.now());
            let Some(batch) = poll_nested_batch(self.input.as_mut()).await? else {
                self.observe_stages(0, self.compiled.len(), started, None)?;
                self.execution.context.check_cancelled()?;
                return Ok(None);
            };
            if let Some(batch) = self.filter(batch, started)? {
                self.execution.context.check_cancelled()?;
                return Ok(Some(batch));
            }
        }
    }

    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        // The input has already advanced past every queued output morsel.
        if self.pending.is_empty() { self.input.remaining() } else { None }
    }
}

impl BatchFilter {
    /// The next output morsel that waits for its turn.
    fn take_pending(&mut self) -> Result<Option<ColumnBatch>> {
        let Some(batch) = self.pending.pop_front() else { return Ok(None) };
        self.execution.context.check_cancelled()?;
        if self.pending.is_empty() {
            self.pending_reservation = None;
        }
        Ok(Some(batch))
    }

    /// The rows of `batch` that every stage keeps, or `None` where one keeps none.
    fn filter(&mut self, batch: ColumnBatch, started: Option<Tick>) -> Result<Option<ColumnBatch>> {
        let morsels = super::vectorized_filter::try_filter_batch_parallel(
            &batch,
            &self.compiled,
            &self.execution,
            self.morsel_config,
        )?;
        let Some((morsels, stage_rows)) = morsels else { return self.filter_serially(batch, started) };
        self.observe_stage_rows(&stage_rows, started)?;
        self.queue(morsels)
    }

    fn filter_serially(&self, mut batch: ColumnBatch, started: Option<Tick>) -> Result<Option<ColumnBatch>> {
        if self.compiled.len() > 1 {
            let mut counts = self.stage_analysis.as_ref().map(|_| Vec::with_capacity(self.compiled.len()));
            let selection = super::vectorized_filter::try_stage_selection(
                &self.compiled, &batch, &self.execution,
                |kept| { if let Some(counts) = &mut counts { counts.push(kept); } },
            )?;
            if let Some(selection) = selection {
                let output = if selection.is_empty() { None } else {
                    Some(batch.select_predicate(&selection, self.execution.context.memory())?)
                };
                if let Some(counts) = counts { self.observe_stage_rows(&counts, started)?; }
                return Ok(output);
            }
        }
        for (index, program) in self.compiled.iter().enumerate() {
            let selection = self.execution.eval_program_selection_with_config(
                program,
                &batch,
                self.morsel_config,
            )?;
            if selection.count() == 0 {
                self.observe_stages(index, self.compiled.len(), started, None)?;
                return Ok(None);
            }
            batch = batch.select_predicate(&selection, self.execution.context.memory())?;
            self.observe_stages(index, index + 1, started, Some(batch.len))?;
        }
        Ok(Some(batch))
    }

    /// Reports the rows that each stage kept, up to the first that kept none.
    fn observe_stage_rows(&self, stage_rows: &[usize], started: Option<Tick>) -> Result<()> {
        for (index, &kept) in stage_rows.iter().enumerate() {
            if kept == 0 {
                return self.observe_stages(index, self.compiled.len(), started, None);
            }
            self.observe_stages(index, index + 1, started, Some(kept))?;
        }
        Ok(())
    }

    /// Gives the first of `morsels` and keeps the others for the next calls.
    fn queue(&mut self, morsels: Vec<ColumnBatch>) -> Result<Option<ColumnBatch>> {
        let mut morsels = morsels.into_iter();
        let first = morsels.next();
        let rest: Vec<ColumnBatch> = morsels.collect();
        if !rest.is_empty() {
            let bytes = step::queue_bytes(rest.len(), size_of::<ColumnBatch>());
            self.pending_reservation = Some(self.execution.context.memory().reserve(bytes)?);
            self.pending.extend(rest);
        }
        Ok(first)
    }
}

/// The rows `predicate` holds at, evaluated via `rtdb_eval::Program`.
#[cfg(test)]
pub fn typed_predicate_mask(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
) -> Result<Vec<bool>> {
    let program = Program::bind_builtin(predicate, schema)?;
    let truth = execution.eval_program_truth(&program, batch)?;
    Ok(truth.into_iter().map(|value| value == Some(true)).collect())
}

/// Binds `predicate` over `schema` and evaluates it over `batch`; a predicate that does not bind is an error.
pub fn predicate_selection(
    batch: &ColumnBatch,
    predicate: &rtdb_plan::Expr,
    schema: &rtdb_plan::Schema,
    execution: &ExpressionExecution,
) -> Result<PredicateSelection> {
    let program = Program::bind_builtin(predicate, schema)?;
    admitted_predicate_selection(batch, execution, &program)
}

/// Evaluates an already bound predicate `program` over `batch`.
pub fn admitted_predicate_selection(
    batch: &ColumnBatch,
    execution: &ExpressionExecution,
    program: &Program,
) -> Result<PredicateSelection> {
    execution.context.check_cancelled()?;
    execution.eval_program_selection(program, batch)
}

/// The immutable binding and its charge.
/// Parameters, outer rows and run constants belong to each invocation.
pub struct ArrowPredicate {
    program: Program,
    _reservation: Arc<MemoryReservation>,
}

/// How a column-wise predicate was admitted.
pub enum ArrowPredicateAdmission {
    Bound(ArrowPredicate),
    /// The query budget cannot hold the bound program now; the caller evaluates the predicate row by row.
    OverBudget,
}

impl ArrowPredicate {
    /// Binds `expression` over `schema` under a reservation from `memory`.
    /// A bind error, or a program that outgrows its allocation bound, is an error; only a budget refusal declines.
    pub fn bind(
        expression: &rtdb_plan::Expr,
        schema: &rtdb_plan::Schema,
        memory: &Arc<MemoryBudget>,
    ) -> Result<ArrowPredicateAdmission> {
        let bytes = step::slot_bytes(rtdb_plan::expression_allocation_bound(expression)?, 4).ok_or_else(size_error)?;
        let Some(mut reservation) = memory.try_reserve(bytes) else {
            return Ok(ArrowPredicateAdmission::OverBudget);
        };
        let program = Program::bind_builtin(expression, schema)?;
        let retained = step::slot_bytes(program.retained_bytes()?, 1).ok_or_else(size_error)?;
        super::sole(&mut reservation)?.settle_to(retained)?;
        Ok(ArrowPredicateAdmission::Bound(Self { program, _reservation: reservation }))
    }

    pub(super) fn program(&self) -> &Program { &self.program }

    /// Only true rows pass a WHERE or ON predicate.
    pub fn selection(&self, batch: &ColumnBatch, execution: &ExpressionExecution) -> Result<PredicateSelection> {
        admitted_predicate_selection(batch, execution, &self.program)
    }
}

pub struct BatchRow<'a> {
    pub batch: &'a ColumnBatch,
    pub row: usize,
    pub admit_dates: bool,
}

impl RowInput for BatchRow<'_> {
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
    programs: Arc<[Program]>,
    execution: ExpressionExecution,
    validate_input: bool,
    order: ProjectionOrder,
    passthrough: usize,
}

impl BatchExpressions {
    pub fn new(
        input: BoxBatchCursor,
        schema: rtdb_plan::Schema,
        expressions: Vec<rtdb_plan::Expr>,
        execution: ExpressionExecution,
    ) -> Result<Self> {
        let programs = expressions
            .iter()
            .map(|expr| Program::bind_builtin(expr, &schema))
            .collect::<Result<_>>()?;
        Ok(Self {
            input,
            programs,
            execution,
            validate_input: false,
            order: ProjectionOrder::Unproven,
            passthrough: 0,
        })
    }

    /// Computes a compiled plan's projections, sharing their bound programs across runs.
    pub fn admitted(
        input: BoxBatchCursor,
        projections: &super::Projections,
        execution: ExpressionExecution,
    ) -> Self {
        Self {
            input,
            programs: Arc::clone(&projections.programs),
            execution,
            validate_input: false,
            order: ProjectionOrder::Unproven,
            passthrough: 0,
        }
    }

    pub(crate) fn appending(input: BoxBatchCursor, projections: &super::Projections, execution: ExpressionExecution) -> Self {
        let mut cursor = Self::admitted(input, projections, execution);
        cursor.passthrough = projections.schema.len();
        cursor
    }

    /// Validate each page before evaluating the ordering expressions, including a computed window order.
    pub(crate) fn with_sort_keys<'a>(
        input: BoxBatchCursor, schema: &Schema, keys: impl Iterator<Item = &'a Expr>, execution: ExpressionExecution,
    ) -> Result<Self> {
        let (passthrough, programs) = bind_appended(schema, keys)?;
        Ok(Self {
            input, programs: programs.into(), execution, validate_input: true,
            order: ProjectionOrder::Unproven, passthrough,
        })
    }

    /// Forwards the primary bound without IID provenance when the order key survives.
    pub fn preserving_remaining(mut self, preserve: bool) -> Self {
        self.order = projection_order(preserve);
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
        if self.validate_input {
            batch.validate_readable(self.execution.context.as_ref())?;
        }
        project_batch(&self.programs, self.passthrough, &self.execution, &batch).map(Some)
    }

    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        super::cursors::projected_bound(self.input.as_ref(), self.order)
    }
}

/// A checked projection evaluates the remaining input columns before its new keys.
pub(super) fn bind_appended<'a>(schema: &Schema, keys: impl IntoIterator<Item = &'a Expr>) -> Result<(usize, Vec<Program>)> {
    let passthrough = super::ProjectionTemplate::copyable_prefix(schema);
    let inherited = schema.fields().iter().skip(passthrough).map(|field| Program::bind_builtin(&field.expression(), schema));
    let keys = keys.into_iter().map(|key| Program::bind_builtin(key, schema));
    Ok((passthrough, inherited.chain(keys).collect::<Result<_>>()?))
}

/// The first `passthrough` input columns followed by one column per bound program.
pub(crate) fn project_batch(programs: &[Program], passthrough: usize, execution: &ExpressionExecution, batch: &ColumnBatch) -> Result<ColumnBatch> {
    let memory = execution.context.memory();
    let width = passthrough.checked_add(programs.len()).ok_or_else(size_error)?;
    let reservation = memory.reserve(projection_page_bytes(width)?)?;
    let mut owners = Vec::with_capacity(width);
    let mut columns = Vec::with_capacity(width);
    for index in 0..passthrough {
        let input = super::column_at(batch, index)?;
        let (column, owner) = input.duplicate_for_projection(batch.column_reservation(index), memory)?;
        columns.push(column);
        owners.push(owner);
    }
    for program in programs {
        let (column, owner) = match project_bound_column(program.root(), batch, memory)? {
            Some(projected) => projected,
            None => execution.eval_program_column(program, batch)?,
        };
        if !copies_input(program.root()) && let Column::Arrow { field, array, .. } = &column {
            rtdb_columnar::validate_projected_decimals(field, array.as_ref())?;
        }
        columns.push(column);
        owners.push(owner);
    }
    Ok(ColumnBatch::from_funded_parts(columns, batch.len, reservation, owners))
}

type ProjectedColumn = (Column, Arc<MemoryReservation>);

/// A direct projection carries the input representation, including raw aggregate coefficients.
fn copies_input(node: &ProgramNode) -> bool {
    match node {
        ProgramNode::Lowered(LoweredNode::Column { .. } | LoweredNode::RowCopy { .. }) => true,
        ProgramNode::Lowered(LoweredNode::Field { input, .. }) =>
            matches!(input.as_ref(), ProgramNode::Lowered(LoweredNode::Column { .. })),
        _ => false,
    }
}

/// The input column that a node reads as it is.
fn column_index(node: &ProgramNode) -> Option<usize> {
    match node {
        ProgramNode::Lowered(LoweredNode::Column { index, .. }) => Some(*index),
        _ => None,
    }
}

fn project_bound_column(node: &ProgramNode, batch: &ColumnBatch, memory: &Arc<MemoryBudget>) -> Result<Option<ProjectedColumn>> {
    let ProgramNode::Lowered(node) = node else { return Ok(None); };
    match node {
        LoweredNode::Column { index, data_type } => project_whole_column(*index, data_type, batch, memory),
        LoweredNode::Struct { fields, data_type } => {
            let indices = fields.iter().map(|(_, node)| column_index(node)).collect::<Option<Vec<_>>>();
            indices.map_or(Ok(None), |indices| project_struct_columns(&indices, data_type, batch, memory))
        }
        LoweredNode::RowCopy { columns, data_type } => {
            let indices = columns.iter().map(|(index, _, _)| *index).collect::<Vec<_>>();
            project_struct_columns(&indices, data_type, batch, memory)
        }
        LoweredNode::Field { input, name, data_type } => {
            column_index(input).map_or(Ok(None), |index| project_struct_child(index, name, data_type, batch, memory))
        }
        _ => Ok(None),
    }
}

fn project_whole_column(
    index: usize, logical: &LogicalType, batch: &ColumnBatch, memory: &Arc<MemoryBudget>,
) -> Result<Option<ProjectedColumn>> {
    let column = super::column_at(batch, index)?;
    let Column::Arrow { logical: Some(actual), field, .. } = column else { return Ok(None); };
    let wrapped = matches!(logical, LogicalType::Maybe(inner) if inner.as_ref() == actual);
    let stable = rtdb_columnar::stable_read_layout(actual, field);
    if !step::reads_in_place(actual == logical, wrapped, *actual == LogicalType::Nothing, stable) {
        return Ok(None);
    }
    column.duplicate_for_projection(batch.column_reservation(index), memory).map(Some)
}

fn project_struct_columns(
    indices: &[usize], logical: &LogicalType, batch: &ColumnBatch, memory: &Arc<MemoryBudget>,
) -> Result<Option<ProjectedColumn>> {
    let field = Arc::new(rtdb_columnar::to_field("value", logical)?);
    let DataType::Struct(fields) = field.data_type() else { return Ok(None); };
    if !step::record_fits(field.is_nullable(), fields.len(), indices.len()) { return Ok(None); }
    let children = indices.iter().zip(fields).map(|(&index, child)| struct_child(index, child, batch));
    let Some(arrays) = children.collect::<Result<Option<Vec<_>>>>()? else { return Ok(None); };
    let bytes = step::record_bytes(field.size(), logical.retained_bytes()?, indices.len(), 2 * size_of::<ArrayRef>())
        .ok_or_else(size_error)?;
    let owner = memory.reserve_with_backing(bytes, indices.iter().map(|&index| Arc::clone(batch.column_reservation(index))))?;
    let array = StructArray::try_new_with_length(fields.clone(), arrays, None, batch.len)
        .map_err(|error| Anomaly::from_code(rtdb_columnar::errors::ARRAY_LAYOUT, error.to_string()))?;
    Ok(Some((Column::Arrow { array: Arc::new(array), field, logical: Some(logical.clone()) }, owner)))
}

/// The array of a column that can stand as `child` of a record.
fn struct_child(index: usize, child: &arrow_schema::Field, batch: &ColumnBatch) -> Result<Option<ArrayRef>> {
    let Column::Arrow { array, field, logical: Some(actual) } = super::column_at(batch, index)? else { return Ok(None); };
    let stands = step::child_stands(
        *actual == rtdb_columnar::from_field(child)?, rtdb_columnar::stable_read_layout(actual, field),
        array.data_type() == child.data_type(), field.metadata() == child.metadata(),
    );
    Ok(stands.then(|| Arc::clone(array)))
}

fn project_struct_child(
    index: usize, name: &str, logical: &LogicalType, batch: &ColumnBatch, memory: &Arc<MemoryBudget>,
) -> Result<Option<ProjectedColumn>> {
    let Column::Arrow { array, field: parent, logical: Some(parent_type) } = super::column_at(batch, index)? else { return Ok(None); };
    let Some(record) = array.as_any().downcast_ref::<StructArray>() else { return Ok(None); };
    if rtdb_columnar::from_field(parent)? != *parent_type { return Ok(None); }
    let Some(at) = record.fields().iter().position(|field| field.name() == name) else { return Ok(None); };
    let field = Arc::new(rtdb_columnar::to_field("value", logical)?);
    let Some(child) = record_child(record, at, logical, &field) else { return Ok(None); };
    let bytes = step::field_bytes(field.size(), logical.retained_bytes()?, batch.len).ok_or_else(size_error)?;
    let owner = memory.reserve_with_backing(bytes, std::iter::once(Arc::clone(batch.column_reservation(index))))?;
    let array = with_record_nulls(record, child)?;
    Ok(Some((Column::Arrow { array, field, logical: Some(logical.clone()) }, owner)))
}

/// The child at `at` of a record, if it can be shared as a column `field` of type `logical`.
fn record_child<'a>(
    record: &'a StructArray, at: usize, logical: &LogicalType, field: &arrow_schema::Field,
) -> Option<&'a ArrayRef> {
    let child = record.columns().get(at)?;
    step::field_stands(
        rtdb_columnar::plain_scalar(logical).is_some_and(rtdb_columnar::copyable),
        child.data_type() == field.data_type(), record.fields().get(at)?.metadata() == field.metadata(),
        field.is_nullable(), record.null_count(), child.null_count(),
    ).then_some(child)
}

/// `child` of a record, null as well where the record is.
fn with_record_nulls(record: &StructArray, child: &ArrayRef) -> Result<ArrayRef> {
    if record.null_count() == 0 {
        return Ok(Arc::clone(child));
    }
    let nulls = NullBuffer::union(record.nulls(), child.nulls());
    let data = child.to_data().into_builder().nulls(nulls).build()
        .map_err(|error| Anomaly::from_code(rtdb_columnar::errors::ARRAY_LAYOUT, error.to_string()))?;
    Ok(make_array(data))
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
    let expected = &super::field_at(schema, position)?.data_type;
    let Some(expansion) = super::unnest::list_expansion(batch, position, expected, context)? else {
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
        let compiled = Program::bind_builtin(predicate, schema)?;
        for start in (0..candidate_count).step_by(FILTERED_UNNEST_CANDIDATE_ROWS) {
            context.check_cancelled()?;
            let window = candidate_window(candidates, start, context.memory())?;
            let window_batch =
                super::unnest::finish_filtered_unnest(batch, &expansion, &window, ordinality, context)?;
            let selection = admitted_predicate_selection(&window_batch, execution, &compiled)?;
            counts.survivors += selection.count() as u64;
            if step::answers_whole(selection.count(), candidate_count, candidates.group_count(), batch.len) {
                return Ok(Some((window_batch, counts)));
            }
            survivors.append_survivors(&window, &selection, context)?;
        }
    }
    survivors.fill_unmatched_until(batch.len, context)?;
    let output = super::unnest::finish_filtered_unnest(
        batch,
        &expansion,
        &Arc::new(survivors),
        ordinality,
        context,
    )?;
    Ok(Some((output, counts)))
}

/// The candidates from `start` on that are filtered at once.
fn candidate_window(candidates: &Arc<UnnestRows>, start: usize, memory: &Arc<MemoryBudget>) -> Result<Arc<UnnestRows>> {
    if step::one_window(candidates.len(), FILTERED_UNNEST_CANDIDATE_ROWS) {
        return Ok(Arc::clone(candidates));
    }
    candidates.candidate_window(start..step::window_end(start, candidates.len(), FILTERED_UNNEST_CANDIDATE_ROWS), memory)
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

    fn request_prefix(&mut self, rows: std::num::NonZeroUsize) { self.input.request_prefix(rows); }

    fn skip_complete_pages(&mut self, rows: u64) -> Result<u64> {
        self.input.skip_complete_pages(rows)
    }

    fn remaining(&self) -> Option<rtdb_storage_encoding::order::OrderBound> {
        self.input.remaining()
    }
}

pub fn project_group_keys(
    input: rtdb_columnar::BoxBatchCursor,
    schema: Schema,
    groups: &[NamedExpr],
    execution: &ExpressionExecution,
) -> Result<(rtdb_columnar::BoxBatchCursor, Schema, Vec<NamedExpr>)> {
    let mut binder = rtdb_plan::Binder::after(&schema)?;
    let computed = groups.iter().filter(|group| !group.is_positional()).count();
    let mut groups = groups.to_vec();
    if computed == 0 { return Ok((input, schema, groups)); }
    let mut fields = Vec::with_capacity(schema.len().checked_add(computed).ok_or_else(size_error)?);
    fields.extend_from_slice(schema.fields());
    let mut expressions = Vec::with_capacity(computed);
    for group in groups.iter_mut().filter(|group| !group.is_positional()) {
        let field = binder.field("_aggregate_input", None, group.expr.data_type())?;
        expressions.push(std::mem::replace(&mut group.expr, field.expression()));
        fields.push(field);
    }
    let output = Schema::new(fields)?;
    let passthrough = schema.len();
    let mut input = BatchExpressions::new(input, schema, expressions, execution.clone())?;
    input.passthrough = passthrough;
    Ok((Box::new(input), output, groups))
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow_array::{ArrayRef, BooleanArray, Int64Array};
    use arrow_buffer::{BooleanBuffer, NullBuffer};
    use arrow_schema::{DataType, Field as ArrowField};
    use rtdb_eval::parameters::BoundParameters;
    use rtdb_plan::{BinaryOp, ColumnId, Expr, Field, Schema, UnaryOp};
    use rtdb_columnar::SelectedColumn;
    use {rtdb_storage_encoding::logical::{LogicalType, ScalarType}, rtdb_value::timestamp::Timestamp};

    use fixtures::fixture_context;

    #[test]
    fn admitted_cursors_keep_programs_without_holding_the_expression_lists() {
        let memory = MemoryBudget::new(1 << 20);
        let execution = ExpressionExecution {
            context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: super::super::expression_execution::OuterRows::empty(&memory).unwrap(),
        };
        let schema = Arc::new(Schema::default());
        let expressions: Arc<[Expr]> = Arc::from([Expr::Literal(Value::Bool(true))]);
        let list = Arc::downgrade(&expressions);
        let predicates = super::super::Predicates::new(Arc::clone(&schema), Arc::clone(&expressions)).unwrap();
        let projections = super::super::Projections::new(schema, expressions).unwrap();
        let input = super::super::single_batch(None, Arc::clone(&execution.context));
        let filter = BatchFilter::admitted(input, &predicates, execution.clone());
        assert!(Arc::ptr_eq(&filter.compiled, &predicates.compiled));
        let cursor = BatchExpressions::admitted(Box::new(filter), &projections, execution);
        assert!(Arc::ptr_eq(&cursor.programs, &projections.programs));
        drop((predicates, projections));
        assert!(list.upgrade().is_none());
        drop(cursor);
    }

    #[test]
    fn a_repeated_arrow_projection_fits_just_the_column_and_owner_slots() {
        let memory = MemoryBudget::new(1 << 20);
        let execution = ExpressionExecution {
            context: fixture_context(Arc::clone(&memory), "UTC", Timestamp(0)),
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: super::super::expression_execution::OuterRows::empty(&memory).unwrap(),
        };
        let ty = LogicalType::Scalar(ScalarType::I64);
        let schema = Schema::new(vec![Field {
            id: ColumnId(4), name: "v".into(), qualifier: None, qualified_only: false, unnamed: false, data_type: ty.clone(),
        }]).unwrap();
        let program = Program::bind_builtin(&schema.fields()[0].expression(), &schema).unwrap();
        let programs = [program.clone(), program];
        let array: ArrayRef = Arc::new(Int64Array::from(vec![4, 8, 15, 16]));
        let column = Column::Arrow { array: Arc::clone(&array), field: Arc::new(rtdb_columnar::to_field("v", &ty).unwrap()), logical: Some(ty) };
        let input = ColumnBatch::settled(vec![column], 4, memory.reserve(0).unwrap()).unwrap();
        let owner = Arc::downgrade(input.column_reservation(0));
        let slots = projection_page_bytes(programs.len()).unwrap();
        let pressure = memory.reserve(memory.available_bytes() - slots).unwrap();
        let output = project_batch(&programs, 0, &execution, &input).unwrap();
        assert_eq!(memory.available_bytes(), 0);
        drop(input);
        assert_eq!((output.columns.len(), output.len), (2, 4));
        for (at, column) in output.columns.iter().enumerate() {
            let Column::Arrow { array: projected, .. } = column else { panic!() };
            assert!(Arc::ptr_eq(projected, &array));
            assert!(Arc::ptr_eq(output.column_reservation(at), &owner.upgrade().unwrap()));
        }
        drop((output, pressure));
        assert!(owner.upgrade().is_none());
    }

    #[test]
    fn a_boolean_predicate_selection_keeps_only_valid_true_bits() {
        let memory = MemoryBudget::new(1 << 20);
        let context = fixture_context(Arc::clone(&memory), "UTC", Timestamp(0));
        let execution = ExpressionExecution {
            context,
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: super::super::expression_execution::OuterRows::empty(&memory).unwrap(),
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
            outer: super::super::expression_execution::OuterRows::empty(&memory).unwrap(),
        };
        let column = schema.fields()[0].expression();
        let five = Expr::Literal(Value::I64(5));
        for (predicate, expected) in [
            (Expr::binary(BinaryOp::GtEq, column.clone(), five.clone()), [Some(false), None, Some(true), Some(true)]),
            (Expr::binary(BinaryOp::Lt, five.clone(), column.clone()), [Some(false), None, Some(false), Some(true)]),
            (Expr::binary(BinaryOp::Eq, column.clone(), five.clone()), [Some(false), None, Some(true), Some(false)]),
            (Expr::binary(BinaryOp::NotEq, five, column), [Some(true), None, Some(false), Some(true)]),
        ] {
            let ArrowPredicateAdmission::Bound(bound) = ArrowPredicate::bind(&predicate, &schema, &memory).unwrap() else {
                panic!("an ample budget binds {predicate:?}");
            };
            let truths = execution.eval_program_truth(&bound.program, &batch).unwrap();
            assert_eq!(truths, expected, "{predicate:?}");
            let passed = bound.selection(&batch, &execution).unwrap();
            let actual: [bool; 4] = std::array::from_fn(|row| passed.contains(row));
            assert_eq!(actual, expected.map(|truth| truth == Some(true)), "{predicate:?}");
        }
    }

    #[test]
    fn a_column_predicate_that_does_not_bind_is_an_error_and_only_a_budget_refusal_declines() {
        let ty = LogicalType::Scalar(ScalarType::Utf8);
        let schema = Schema::new(vec![Field {
            id: ColumnId(0),
            name: "s".into(),
            qualifier: None,
            qualified_only: false,
            unnamed: false,
            data_type: ty,
        }])
        .unwrap();
        let like = |pattern: &str| Expr::Like {
            expr: Box::new(schema.fields()[0].expression()),
            pattern: Box::new(Expr::Literal(Value::Utf8(pattern.into()))),
            escape: Some('\\'),
            case_insensitive: false,
            negated: false,
        };

        let ample = MemoryBudget::new(1 << 20);
        let dangling = like("a\\");
        let error = ArrowPredicate::bind(&dangling, &schema, &ample).err().expect("a dangling escape does not bind");
        assert_eq!(error.code.name, "rtdb.lang/invalid-escape-sequence");
        assert_eq!(ample.used_bytes(), 0);

        let valid = like("a%");
        assert!(matches!(ArrowPredicate::bind(&valid, &schema, &ample).unwrap(), ArrowPredicateAdmission::Bound(_)));
        let exhausted = MemoryBudget::new(0);
        assert!(matches!(ArrowPredicate::bind(&valid, &schema, &exhausted).unwrap(), ArrowPredicateAdmission::OverBudget));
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
