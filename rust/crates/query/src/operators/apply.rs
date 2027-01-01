use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use rtdb_columnar::BoxBatchCursor;
use rtdb_plan::{ApplyKind, Expr, Relation, RelationNode};
use rtdb_storage_encoding::value::Value;

use super::EmittedRelation;
use super::mark::MarkPredicate;
use super::expression_execution::{ExpressionContext, ExpressionExecution};
use super::trace::OperatorObservation;
use super::unnest::FilteredUnnestCounts;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, BooleanArray, StructArray, builder::BooleanBuilder};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    ApplyPages, Column, ColumnBatch, FundedColumn, PredicateSelection, captured_list_child, copyable, plain_scalar, poll_nested_batch,
    size_error, stable_read_layout,
};
use rtdb_plan::Schema;
use {rtdb_value::error::Result, rtdb_storage_encoding::logical::LogicalType};

use super::invalid;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod apply_step;
use apply_step as step;

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = super::sole(reservation)?;
    lease.extend(bytes)
}

pub fn document_batch(
    batch: &ColumnBatch,
    positions: &[usize],
    schema: &Schema,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let base = rtdb_plan::schema_allocation_bound(schema)?;
    let mut reservation = memory.reserve(base)?;
    let (fields, arrays, fallback) = match document_fields(batch, positions, schema, &mut reservation, memory)? {
        Some((fields, arrays)) => (fields.into(), arrays, None),
        None => {
            super::sole(&mut reservation)?.settle_to(base)?;
            let projection = rtdb_columnar::gather::project_columns(batch, positions, rtdb_columnar::gather::SelectionCustody::Copy, memory)?;
            let output = super::result::column_batch(schema, memory, projection)?;
            (output.as_record_batch().schema_ref().fields().clone(), output.as_record_batch().columns().to_vec(), output.schema_reservation().cloned())
        }
    };
    let record = StructArray::try_new_with_length(fields, arrays, None, batch.len)
        .map_err(|error| invalid(super::errors::APPLY_DOCUMENT, error.to_string()))?;
    let field = Arc::new(ArrowField::new("doc", record.data_type().clone(), false));
    let logical = rtdb_columnar::from_field(&field)?;
    admit(&mut reservation, field.size().checked_add(logical.retained_bytes()?).ok_or_else(size_error)?)?;
    if let Some(fallback) = fallback {
        reservation = memory.reserve_with_backing(0, [reservation, fallback].into_iter())?;
    }
    Ok(ColumnBatch::sharing(
        vec![Column::Arrow { array: Arc::new(record), field, logical: Some(logical) }],
        batch.len,
        reservation,
    ))
}

/// One column of a page as one array, with the reservation that pays for it.
type DocumentSource = (ArrayRef, Arc<ArrowField>, Option<LogicalType>, Arc<MemoryReservation>);

/// The rows of a column as one array. `None` where they differ in layout.
fn document_source(
    column: &Column, owner: &Arc<MemoryReservation>, rows: usize, memory: &Arc<MemoryBudget>,
) -> Result<Option<DocumentSource>> {
    let selected = match column {
        Column::Arrow { array, field, logical } => {
            return Ok(Some((Arc::clone(array), Arc::clone(field), logical.clone(), Arc::clone(owner))));
        }
        Column::Selected(selected) => selected,
    };
    if let Some(((array, field, logical, custody), held)) = selected.contiguous_source(0..rows) {
        let array = if step::is_whole(held.len(), array.len()) {
            Arc::clone(array)
        } else {
            array.slice(held.start, held.len())
        };
        return Ok(Some((array, Arc::clone(field), logical.clone(), Arc::clone(custody.as_ref().unwrap_or(owner)))));
    }
    Ok(selected.uniform_fragment_vector(0..rows, memory)?
        .map(|((array, field, logical), charge)| (array, field, logical, charge)))
}

/// Whether no row that a page takes from an array breaks the promise of a field that is not nullable.
fn nulls_fit(field: &ArrowField, array: &ArrayRef, mut rows: std::ops::Range<usize>) -> bool {
    field.is_nullable() || array.null_count() == 0 || rows.all(|row| array.is_valid(row))
}

/// Whether the values of a declared type can leave an array as they stand in it.
fn values_copy(declared: &LogicalType, field: &ArrowField) -> bool {
    plain_scalar(declared).is_some_and(copyable)
        || matches!(field.data_type(), DataType::List(child) | DataType::FixedSizeList(child, _)
            if captured_list_child(child))
}

/// Whether a field without a logical type is laid out as the declared one says.
fn field_as_declared(declared: &LogicalType, field: &ArrowField) -> bool {
    stable_read_layout(declared, field)
        && rtdb_columnar::to_field(field.name(), declared).is_ok_and(|expected| expected == *field)
}

/// The array, field and logical type of a column whose rows stand in one array, and which of its rows they are.
type PageVector<'a> = (&'a ArrayRef, &'a Arc<ArrowField>, &'a Option<LogicalType>, std::ops::Range<usize>);

fn page_vector(column: &Column, rows: usize) -> Option<PageVector<'_>> {
    match column {
        Column::Arrow { array, field, logical } => (array.len() == rows).then_some((array, field, logical, 0..rows)),
        Column::Selected(selected) => {
            let ((array, field, logical, _), held) = selected.contiguous_source(0..rows)?;
            Some((array, field, logical, held))
        }
    }
}

/// Whether a column holds its declared type in the layout of that type.
fn column_as_declared(batch: &ColumnBatch, position: usize, declared: &LogicalType) -> bool {
    let Some((array, field, logical, rows)) = batch.columns.get(position).and_then(|column| page_vector(column, batch.len))
        else { return false; };
    let plain = field.metadata().is_empty() && array.data_type() == field.data_type();
    let typed = logical.as_ref().is_none_or(|ty| ty == declared);
    plain && typed && nulls_fit(field, array, rows) && values_copy(declared, field) && field_as_declared(declared, field)
}

/// What a document column reserves for its array and field.
fn document_charge(array: &ArrayRef, field: &ArrowField) -> Result<usize> {
    let descriptors = step::descriptor_bytes(array.get_array_memory_size(), array.get_buffer_memory_size());
    step::column_bytes(descriptors, field.size()).ok_or_else(size_error)
}

fn document_fields(
    batch: &ColumnBatch,
    positions: &[usize],
    schema: &Schema,
    reservation: &mut Arc<MemoryReservation>,
    memory: &Arc<MemoryBudget>,
) -> Result<Option<(Vec<ArrowField>, Vec<ArrayRef>)>> {
    let mut fields = Vec::with_capacity(positions.len());
    let mut arrays = Vec::with_capacity(positions.len());
    let mut all_declared_layouts = None;
    for (&position, output) in positions.iter().zip(schema.fields()) {
        let column = super::column_at(batch, position)?;
        let Some((array, field, logical, custody)) =
            document_source(column, batch.column_reservation(position), batch.len, memory)? else { return Ok(None); };
        let compatible = match logical.as_ref() {
            Some(ty) => *ty != LogicalType::Nothing && stable_read_layout(ty, &field),
            None => *all_declared_layouts.get_or_insert_with(|| positions.iter().zip(schema.fields())
                .all(|(&position, output)| column_as_declared(batch, position, &output.data_type))),
        };
        if !compatible {
            return Ok(None);
        }
        admit(reservation, document_charge(&array, &field)?)?;
        arrays.push(Arc::clone(FundedColumn::admit_transport(array, custody, None)?.array()));
        fields.push(field.as_ref().clone().with_name(output.name.clone()));
    }
    Ok(Some((fields, arrays)))
}

pub struct BatchFilteredUnnestPlan {
    list: usize,
    scalar_arguments: Vec<usize>,
    schema: Schema,
    predicate: Expr,
    ordinality: Option<String>,
}

impl BatchFilteredUnnestPlan {
    pub fn new(input: &EmittedRelation, dependent: &EmittedRelation, arguments: &[(usize, Expr)]) -> Result<Option<Self>> {
        let Some((list, _, ordinality, predicate)) = rtdb_plan::filtered_left_unnest_source(
            input.relation(), dependent.relation(), arguments,
        ) else { return Ok(None); };
        let Some(scalar_arguments) = scalar_positions(input.schema(), arguments, list.id)? else { return Ok(None); };
        if !emits_declared(dependent) { return Ok(None); }
        let Some(position) = input.schema().position(list.id) else { return Ok(None); };
        let schema = input.schema().concat(dependent.schema())?;
        let ordinality = ordinality.map(|field| field.name.clone());
        Ok(Some(Self { list: position, scalar_arguments, schema, predicate, ordinality }))
    }
}

/// Where the input holds each argument beside the list. `None` where one is no column of the type that the plan states.
fn scalar_positions(
    input: &Schema, arguments: &[(usize, Expr)], list: rtdb_plan::ColumnId,
) -> Result<Option<Vec<usize>>> {
    let mut positions = Vec::new();
    for (_, expr) in arguments {
        let Expr::Column { id, data_type } = expr else { return Ok(None); };
        let Some(position) = input.position(*id) else { return Ok(None); };
        let actual = &super::field_at(input, position)?.data_type;
        if data_type.join(actual) != *data_type { return Ok(None); }
        if *id != list { positions.push(position); }
    }
    Ok(Some(positions))
}

/// Whether a dependent input emits no more than its plan declares, with nulls for a row without a match.
fn emits_declared(dependent: &EmittedRelation) -> bool {
    dependent.relation().schema().fields().iter().zip(dependent.schema().fields()).all(|(declared, actual)| {
        let expected = declared.data_type.clone().maybe();
        expected.join(&actual.data_type) == expected
    })
}

pub struct BatchFilteredUnnest {
    input: rtdb_columnar::BoxBatchCursor,
    expansion: BatchFilteredUnnestPlan,
    fallback: BatchApplyPlan,
    counts: Option<FilteredUnnestCounts>,
}

impl BatchFilteredUnnest {
    pub fn new(input: BoxBatchCursor, expansion: BatchFilteredUnnestPlan, fallback: BatchApplyPlan) -> Self {
        let counts = fallback.inner_executions.as_ref().map(|_| FilteredUnnestCounts::default());
        Self { input, expansion, fallback, counts }
    }

    /// The rows of a page whose captured lists expand together. `None` where its layouts do not allow it.
    async fn expanded(&mut self, batch: &ColumnBatch) -> Result<Option<ColumnBatch>> {
        let plan = &self.expansion;
        let compatible = plan.scalar_arguments.iter().all(|&position| plan.schema.fields().get(position)
            .is_some_and(|field| super::unnest::compatible_unnest_argument(batch, position, &field.data_type)));
        if !compatible { return Ok(None); }
        let Some((output, counts)) = super::expressions::expand_filtered_list(
            batch, plan.list, &plan.schema, &plan.predicate, plan.ordinality.as_deref(), &self.fallback.expressions,
        ).await? else { return Ok(None); };
        if let Some(total) = &mut self.counts {
            total.candidates = step::counted(total.candidates, counts.candidates);
            total.survivors = step::counted(total.survivors, counts.survivors);
        }
        Ok(Some(output))
    }
}

impl Drop for BatchFilteredUnnest {
    fn drop(&mut self) {
        self.fallback.report_opens();
        if let Some(counts) = &self.counts {
            let observation = &self.fallback.observation;
            observation.add_counter(super::trace::OperatorCounter::LeftUnnestCandidates, counts.candidates);
            observation.add_counter(super::trace::OperatorCounter::LeftUnnestSurvivors, counts.survivors);
        }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for BatchFilteredUnnest {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let context = Arc::clone(&self.fallback.expressions.context);
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(&*context)?;
            if batch.len == 0 { continue; }
            if let Some(output) = self.expanded(&batch).await? { return Ok(Some(output)); }
            if let Some(output) = self.fallback.joined(&Arc::new(batch)).await? { return Ok(Some(output)); }
        }
    }
}

pub struct BatchApply {
    input: rtdb_columnar::BoxBatchCursor,
    plan: BatchApplyPlan,
}

impl BatchApply {
    pub fn new(input: BoxBatchCursor, plan: BatchApplyPlan) -> Self { Self { input, plan } }
}

#[derive(Clone, Copy)]
pub enum ApplyReuse { Uncorrelated, I64Column(usize) }

/// Where the search for a reusable dependent input goes on.
enum ReuseStep<'a> {
    /// The rows are read here, and depend on nothing but the argument.
    Read,
    Under(&'a Relation),
    /// This filter compares the argument, and nothing below it may.
    Keyed(&'a Relation),
}

fn i64_type() -> LogicalType { LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::I64) }

fn is_i64(ty: &LogicalType) -> bool { *ty == i64_type() || *ty == i64_type().maybe() }

/// Whether an expression is a 64-bit integer column that the schema emits as the plan types it.
fn is_i64_column(expr: &Expr, schema: &Schema) -> bool {
    matches!(expr, Expr::Column { id, data_type } if is_i64(data_type)
        && schema.get(*id).is_some_and(|field| field.data_type == *data_type))
}

fn is_i64_parameter(expr: &Expr, parameter: usize) -> bool {
    matches!(expr, Expr::Parameter { index, data_type } if *index == parameter && is_i64(data_type))
}

/// Whether a predicate only compares a column with the parameter.
fn compares_parameter(predicate: &Expr, schema: &Schema, parameter: usize) -> bool {
    let Expr::Binary { op: rtdb_plan::BinaryOp::Eq, left, right } = predicate else { return false };
    [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())].into_iter()
        .any(|(key, capture)| is_i64_column(key, schema) && is_i64_parameter(capture, parameter))
}

fn reads_as_given(time: &rtdb_plan::TemporalFilter) -> bool {
    matches!(time, rtdb_plan::TemporalFilter::Default | rtdb_plan::TemporalFilter::All)
}

/// Whether a scan of stored rows depends on nothing but the parameter that is still to be compared.
fn scan_reads_key(scan: &rtdb_plan::Scan, schema: &Schema, parameter: Option<usize>) -> bool {
    let keyed = match (parameter, scan.predicates.as_slice()) {
        (Some(index), [predicate]) => compares_parameter(predicate, schema, index),
        _ => false,
    };
    scan.table.source().is_stored() && scan.access.is_plain()
        && reads_as_given(&scan.valid_time) && reads_as_given(&scan.system_time)
        && step::reads_key(parameter.is_some(), scan.predicates.len(), keyed)
}

fn only_columns<'a>(mut exprs: impl Iterator<Item = &'a Expr>) -> bool {
    exprs.all(|expr| matches!(expr, Expr::Column { .. }))
}

impl<'a> ReuseStep<'a> {
    fn when(self, admitted: bool) -> Option<Self> { admitted.then_some(self) }

    /// The step at one relation, where `parameter` is still to be compared. `None` where an answer may not be reused.
    fn at(dependent: &'a Relation, parameter: Option<usize>) -> Option<Self> {
        match dependent.node() {
            RelationNode::Scan(scan) => Self::Read.when(scan_reads_key(scan, dependent.schema(), parameter)),
            RelationNode::Reference { .. } => Self::Read.when(parameter.is_none()),
            RelationNode::Filter { input, predicate } =>
                Self::Keyed(input).when(compares_parameter(predicate, input.schema(), parameter?)),
            RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. } =>
                Self::Under(input).when(only_columns(expressions.iter().map(|named| &named.expr))),
            RelationNode::Sort { input, order_by } | RelationNode::SortLimit { input, order_by, offset: None, fetch: None } =>
                Self::Under(input).when(only_columns(order_by.iter().map(|key| &key.expr))),
            _ => None,
        }
    }
}

impl ApplyReuse {
    /// What the arguments make an answer depend on, and the parameter that the dependent input must compare.
    fn of_arguments(outer: &Schema, arguments: &[(usize, Expr)]) -> Option<(Self, Option<usize>)> {
        match arguments {
            [] => Some((Self::Uncorrelated, None)),
            [(index, column @ Expr::Column { id, .. })] if is_i64_column(column, outer) =>
                Some((Self::I64Column(outer.position(*id)?), Some(*index))),
            _ => None,
        }
    }

    pub fn admit(mut dependent: &Relation, outer: &Schema, arguments: &[(usize, Expr)]) -> Option<Self> {
        let (reuse, mut parameter) = Self::of_arguments(outer, arguments)?;
        loop {
            match ReuseStep::at(dependent, parameter)? {
                ReuseStep::Read => return Some(reuse),
                ReuseStep::Under(input) => dependent = input,
                ReuseStep::Keyed(input) => {
                    parameter = None;
                    dependent = input;
                }
            }
        }
    }

    fn key(self, batch: &rtdb_columnar::ColumnBatch, row: usize) -> Option<Option<i64>> {
        let Self::I64Column(position) = self else { return Some(None) };
        let Some((array, field, logical, offset)) = batch.columns.get(position)?.arrow_cell(row)? else { return Some(None) };
        if array.data_type() == &arrow_schema::DataType::Null { return Some(None); }
        if !logical.map_or_else(|| field.metadata().is_empty(), is_i64) {
            return None;
        }
        i64_cell(array, offset)
    }
}

/// The integer in a cell, or that it is null. `None` where the array holds something else.
fn i64_cell(array: &dyn Array, offset: usize) -> Option<Option<i64>> {
    use rtdb_columnar::{Cells, Raw};
    let cells = Cells::open(array).ok()??;
    if cells.kind() != rtdb_storage_encoding::column_type::ColumnKind::Int64 { return None; }
    match cells.get(offset).ok()? {
        Some(Raw::I64(value)) => Some(Some(value)),
        Some(_) => None,
        None => Some(None),
    }
}

struct CompletedApplies {
    reuse: ApplyReuse,
    spans: std::collections::VecDeque<(Option<i64>, std::ops::Range<usize>)>,
    _reservation: Arc<rtdb_budget::memory::MemoryReservation>,
}

impl CompletedApplies {
    const KEYS: usize = 16;

    fn new(reuse: ApplyReuse, memory: &Arc<rtdb_budget::memory::MemoryBudget>) -> Option<Self> {
        let reservation = memory.reserve(1024).ok()?;
        Some(Self { reuse, spans: std::collections::VecDeque::with_capacity(Self::KEYS), _reservation: reservation })
    }

    fn lookup(&mut self, key: Option<i64>) -> Option<std::ops::Range<usize>> {
        let index = self.spans.iter().position(|(previous, _)| *previous == key)?;
        let entry = self.spans.remove(index)?;
        let spans = entry.1.clone();
        self.spans.push_back(entry);
        Some(spans)
    }

    fn remember(&mut self, key: Option<i64>, spans: std::ops::Range<usize>) {
        if step::is_full(self.spans.len(), Self::KEYS) { self.spans.pop_front(); }
        self.spans.push_back((key, spans));
    }
}

/// The answers kept for a page and the key of this row, where the row has one that may be reused.
fn keyed_answers<'a>(
    completed: &'a mut Option<CompletedApplies>, batch: &ColumnBatch, row: usize,
) -> Option<(Option<i64>, &'a mut CompletedApplies)> {
    let cache = completed.as_mut()?;
    Some((cache.reuse.key(batch, row)?, cache))
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = Result<T>> + Send>>;
type OpenDependent = Box<dyn FnOnce() -> BoxFuture<BoxBatchCursor> + Send>;

/// A bound dependent input can be opened lazily after checking the per-page reuse cache.
pub struct BoundDependent {
    expressions: ExpressionExecution,
    open: OpenDependent,
}

impl BoundDependent {
    pub fn new(expressions: ExpressionExecution, open: impl FnOnce() -> BoxFuture<BoxBatchCursor> + Send + 'static) -> Self {
        Self { expressions, open: Box::new(open) }
    }
}

pub struct BatchApplyPlan {
    dependent: Arc<EmittedRelation>,
    bind: Box<dyn Fn(Arc<ColumnBatch>, usize) -> BoxFuture<BoundDependent> + Send + Sync>,
    kind: ApplyKind,
    document_field: Option<rtdb_plan::Field>,
    comparison: Option<MarkPredicate>,
    reuse: Option<ApplyReuse>,
    inner_executions: Option<AtomicU64>,
    expressions: ExpressionExecution,
    observation: Arc<dyn OperatorObservation>,
}

impl BatchApplyPlan {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dependent: Arc<EmittedRelation>, kind: ApplyKind, document_field: Option<rtdb_plan::Field>,
        comparison: Option<MarkPredicate>, reuse: Option<ApplyReuse>, expressions: ExpressionExecution,
        observation: Arc<dyn OperatorObservation>,
        bind: impl Fn(Arc<ColumnBatch>, usize) -> BoxFuture<BoundDependent> + Send + Sync + 'static,
    ) -> Self {
        let inner_executions = expressions.context.observes_operators().then(|| AtomicU64::new(0));
        Self { dependent, bind: Box::new(bind), kind, document_field, comparison, reuse, inner_executions, expressions, observation }
    }

    fn report_opens(&self) {
        if let Some(opens) = &self.inner_executions {
            self.observation.add_counter(
                super::trace::OperatorCounter::InnerExecutions,
                opens.load(Ordering::Relaxed),
            );
        }
    }

    async fn bind(&self, batch: &Arc<rtdb_columnar::ColumnBatch>, row: usize) -> Result<BoundDependent> {
        (self.bind)(Arc::clone(batch), row).await
    }

    async fn dependent_batches(&self, batch: &Arc<rtdb_columnar::ColumnBatch>, row: usize) -> Result<rtdb_columnar::BoxBatchCursor> {
        self.open_dependent(self.bind(batch, row).await?.open).await
    }

    async fn open_dependent(&self, open: OpenDependent) -> Result<rtdb_columnar::BoxBatchCursor> {
        if let Some(opens) = &self.inner_executions {
            opens.store(step::counted(opens.load(Ordering::Relaxed), 1), Ordering::Relaxed);
        }
        open().await
    }

    fn completed(&self, rows: usize) -> Option<CompletedApplies> {
        self.reuse.filter(|_| step::may_reuse(rows))
            .and_then(|reuse| CompletedApplies::new(reuse, self.expressions.context.memory()))
    }

    /// Where the dependent input holds each field of a document, by name, and the schema of the document.
    fn document_layout(&self) -> Result<(Vec<usize>, Schema)> {
        let dependent = self.dependent.schema();
        let order: BTreeMap<_, _> = dependent.fields().iter().enumerate().map(|(index, field)| (field.name.as_str(), index)).collect();
        let positions = order.into_values().collect::<Vec<_>>();
        let fields = positions.iter().map(|&position| super::field_at(dependent, position).cloned()).collect::<Result<Vec<_>>>()?;
        Ok((positions, Schema::new(fields)?))
    }

    /// Opens the dependent input of a row and adds each of its pages as documents.
    async fn push_documents(
        &self, open: OpenDependent, row: usize, positions: &[usize], schema: &Schema, pages: &mut ApplyPages,
    ) -> Result<()> {
        let context = self.expressions.context.as_ref();
        let one = self.kind != ApplyKind::PullMany;
        let mut input = self.open_dependent(open).await?;
        let before = pages.len();
        while let Some(page) = poll_nested_batch(input.as_mut()).await? {
            if page.len == 0 { continue; }
            page.validate_readable(context)?;
            super::admit_matches(one, pages.len() - before, page.len)?;
            pages.end_after(page.len)?;
            pages.push(row, Some(document_batch(&page, positions, schema, context.memory())?))?;
        }
        Ok(())
    }

    async fn documents(&self, batch: Arc<rtdb_columnar::ColumnBatch>, output: &rtdb_plan::Field) -> Result<rtdb_columnar::ColumnBatch> {
        let context = self.expressions.context.as_ref();
        let memory = context.memory();
        let width = step::page_bytes(self.dependent.schema().fields().len(), 256, 0)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Apply document fields overflow"))?;
        let _fields = memory.reserve(width)?;
        let (positions, schema) = self.document_layout()?;
        let mut pages = ApplyPages::new(memory)?;
        let mut list = if self.kind == ApplyKind::PullMany { Some(DocumentLists::new(batch.len, memory)?) } else { None };
        let mut completed = self.completed(batch.len);
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let bound = self.bind(&batch, row).await?;
            let before = pages.len();
            let mut cached = keyed_answers(&mut completed, &batch, row);
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(row, spans, context)?;
            } else {
                let first = pages.span_count();
                self.push_documents(bound.open, row, &positions, &schema, &mut pages).await?;
                if let Some((key, cache)) = cached { cache.remember(key, first..pages.span_count()); }
            }
            close_document(row, before, &mut pages, list.as_mut())?;
        }
        drop(completed);
        context.check_cancelled()?;
        finish_documents(batch, &pages, list, output, memory)
    }

    /// Opens the dependent input of a row and adds each of its pages, or one row of nulls where the kind asks for it.
    async fn push_matches(&self, open: OpenDependent, row: usize, pages: &mut ApplyPages) -> Result<()> {
        let context = self.expressions.context.as_ref();
        let single = matches!(self.kind, ApplyKind::Single | ApplyKind::Scalar);
        let mut cursor = self.open_dependent(open).await?;
        let before = pages.len();
        while let Some(output) = poll_nested_batch(cursor.as_mut()).await? {
            if output.len == 0 { continue; }
            output.validate_readable(context)?;
            super::admit_matches(single, pages.len() - before, output.len)?;
            pages.push(row, Some(output))?;
        }
        if step::gives_nulls(before, pages.len(), self.kind == ApplyKind::Left, single) { pages.push(row, None)?; }
        Ok(())
    }

    async fn joined(&self, batch: &Arc<rtdb_columnar::ColumnBatch>) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let context = self.expressions.context.as_ref();
        let mut pages = ApplyPages::new(context.memory())?;
        let mut completed = self.completed(batch.len);
        for source_row in 0..batch.len {
            context.check_cancelled_at(source_row)?;
            let bound = self.bind(batch, source_row).await?;
            let mut cached = keyed_answers(&mut completed, batch, source_row);
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(source_row, spans, context)?;
                continue;
            }
            let first = pages.span_count();
            self.push_matches(bound.open, source_row, &mut pages).await?;
            if let Some((key, cache)) = cached {
                cache.remember(key, first..pages.span_count());
            }
        }
        drop(completed);
        if pages.len() == 0 { return Ok(None); }
        pages.joined(batch, self.dependent.schema().len(), context).map(Some)
    }

    /// The first page of a dependent input that has a row.
    async fn first_page(&self, cursor: &mut BoxBatchCursor) -> Result<Option<ColumnBatch>> {
        while let Some(page) = poll_nested_batch(cursor.as_mut()).await? {
            if page.len > 0 {
                page.validate_readable(&*self.expressions.context)?;
                return Ok(Some(page));
            }
        }
        Ok(None)
    }

    /// What the dependent input says of one row: its mark, or whether the row stays.
    async fn tested_row(&self, batch: &Arc<ColumnBatch>, row: usize) -> Result<Option<bool>> {
        if let Some(comparison) = &self.comparison {
            let bound = self.bind(batch, row).await?;
            let dependent = self.open_dependent(bound.open).await?;
            return comparison.correlated_batch_mark(batch, row, dependent, &bound.expressions).await;
        }
        let mut cursor = self.dependent_batches(batch, row).await?;
        let first = self.first_page(&mut cursor).await?;
        match self.kind {
            ApplyKind::Semi => Ok(Some(step::keeps_row(first.is_some(), true))),
            ApplyKind::Anti => Ok(Some(step::keeps_row(first.is_some(), false))),
            ApplyKind::Exists => Ok(Some(first.is_some())),
            ApplyKind::Mark => apply_batch_mark(&mut cursor, first, self.expressions.context.as_ref()).await,
            _ => Err(super::broken("A joining apply reached the marking path")),
        }
    }

    /// The rows of a page that stay, or all of them with their marks. `None` where none stays.
    async fn tested(&self, batch: Arc<ColumnBatch>) -> Result<Option<ColumnBatch>> {
        let context = self.expressions.context.as_ref();
        let memory = context.memory();
        let bitmaps = if self.kind == ApplyKind::Mark { 2 } else { 1 };
        let bytes = step::page_bytes(batch.len.div_ceil(8), bitmaps, 512)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Apply output allocation overflow"))?;
        let reservation = memory.reserve(bytes)?;
        let mut marks = BooleanBuilder::with_capacity(batch.len);
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let mark = self.tested_row(&batch, row).await?;
            marks.append_option(mark);
        }
        let mut batch = sole_input(batch, "Apply input remains borrowed")?;
        let marks = marks.finish();
        if matches!(self.kind, ApplyKind::Semi | ApplyKind::Anti) {
            let selected = PredicateSelection::from_arrow(marks, reservation)?;
            if selected.is_empty() { return Ok(None); }
            return batch.select_predicate(&selected, memory).map(Some);
        }
        batch.append_column(mark_column(marks, self.kind)?, reservation, memory)?;
        Ok(Some(batch))
    }
}

/// Refusal when a dependent plan cannot supply an owned Arrow page.
pub fn invalid_input(reason: &'static str) -> rtdb_value::error::Anomaly {
    invalid(super::errors::APPLY_INPUT, reason)
}

/// The input page once no dependent input borrows it.
fn sole_input(batch: Arc<ColumnBatch>, borrowed: &'static str) -> Result<ColumnBatch> {
    Arc::try_unwrap(batch).map_err(|_| invalid_input(borrowed))
}

fn mark_column(marks: BooleanArray, kind: ApplyKind) -> Result<Column> {
    let array = Arc::new(marks);
    let ty = LogicalType::Scalar(rtdb_storage_encoding::logical::ScalarType::Bool);
    let ty = if kind == ApplyKind::Mark { ty.maybe() } else { ty };
    let field = Arc::new(rtdb_columnar::to_field("mark", &ty)?);
    Ok(Column::Arrow { array, field, logical: Some(ty) })
}

/// The list of documents of each row, as they are gathered.
struct DocumentLists {
    offsets: Vec<i32>,
    valid: Vec<bool>,
    reservation: Arc<MemoryReservation>,
}

impl DocumentLists {
    fn new(rows: usize, memory: &Arc<MemoryBudget>) -> Result<Self> {
        let bytes = step::page_bytes(rows, 32, 4096)
            .ok_or_else(|| invalid(super::errors::ROW_SIZE, "Apply list offsets overflow"))?;
        let reservation = memory.reserve(bytes)?;
        let mut offsets = Vec::with_capacity(rows + 1);
        offsets.push(0i32);
        Ok(Self { offsets, valid: Vec::with_capacity(rows), reservation })
    }
}

/// Ends the documents of a row that began at `before`: its list, or a null where a single document is missing.
fn close_document(row: usize, before: usize, pages: &mut ApplyPages, list: Option<&mut DocumentLists>) -> Result<()> {
    match list {
        Some(list) => {
            list.offsets.push(pages.len() as i32);
            list.valid.push(before < pages.len());
        }
        None if step::gives_nulls(before, pages.len(), false, true) => pages.push(row, None)?,
        None => (),
    }
    Ok(())
}

fn finish_documents(
    batch: Arc<ColumnBatch>, pages: &ApplyPages, list: Option<DocumentLists>, output: &rtdb_plan::Field,
    memory: &Arc<MemoryBudget>,
) -> Result<ColumnBatch> {
    let mut batch = sole_input(batch, "Apply document input remains borrowed")?;
    if let Some(DocumentLists { offsets, valid, reservation }) = list {
        pages.append_lists(&mut batch, offsets, valid, &output.name, &output.data_type, reservation, memory)?;
    } else {
        let (column, charge) = pages.dependent_column(0, memory)?;
        batch.append_column(column, charge, memory)?;
    }
    Ok(batch)
}

impl Drop for BatchApply {
    fn drop(&mut self) {
        self.plan.report_opens();
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for BatchApply {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let plan = &self.plan;
        let context = plan.expressions.context.as_ref();
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(context)?;
            let batch = Arc::new(batch);
            if let Some(field) = &plan.document_field { return plan.documents(batch, field).await.map(Some); }
            let output = if matches!(plan.kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar) {
                plan.joined(&batch).await?
            } else {
                plan.tested(batch).await?
            };
            if output.is_some() { return Ok(output); }
        }
    }
}

/// The three-valued answer that a comparison gave for one row.
fn read_mark(page: &ColumnBatch, row: usize, context: &dyn ExpressionContext) -> Result<Option<bool>> {
    use super::ScalarKey;
    let mistyped = || invalid(super::errors::MARK_TYPE, "Mark comparison must return Boolean or null");
    let column = page.columns.first().ok_or_else(mistyped)?;
    match column.arrow_cell(row).and_then(ScalarKey::read) {
        Some(ScalarKey::Bool(answer)) => return Ok(Some(answer)),
        Some(ScalarKey::Null) => return Ok(None),
        _ => (),
    }
    let _cell = context.memory().reserve(column.bound(row)?)?;
    match column.value(row)? {
        Value::Bool(answer) => Ok(Some(answer)),
        Value::Null | Value::Undefined => Ok(None),
        _ => Err(mistyped()),
    }
}

async fn apply_batch_mark(cursor: &mut rtdb_columnar::BoxBatchCursor, mut next: Option<rtdb_columnar::ColumnBatch>, context: &dyn ExpressionContext) -> Result<Option<bool>> {
    let mut mark = Some(false);
    while let Some(page) = next {
        page.validate_readable(context)?;
        for row in 0..page.len {
            context.check_cancelled_at(row)?;
            mark = step::either(mark, read_mark(&page, row, context)?);
            if step::is_settled(mark) { return Ok(mark); }
        }
        next = rtdb_columnar::poll_nested_batch(cursor.as_mut()).await?;
    }
    Ok(mark)
}
