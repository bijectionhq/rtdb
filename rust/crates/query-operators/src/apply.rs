use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};

use async_trait::async_trait;
use rtdb_columnar::BoxBatchCursor;
use rtdb_plan::{ApplyKind, Expr, Relation, RelationNode};
use rtdb_value::value::Value;

use crate::EmittedRelation;
use crate::expression_execution::{ExpressionContext, ExpressionExecution};
use crate::trace::OperatorObservation;
use crate::unnest::FilteredUnnestCounts;

use std::sync::Arc;

use arrow_array::{Array, ArrayRef, StructArray};
use arrow_schema::{DataType, Field as ArrowField};
use rtdb_budget::memory::{MemoryBudget, MemoryReservation};
use rtdb_columnar::{
    Column, ColumnBatch, FundedColumn, captured_list_child, copyable, plain_scalar,
    size_error, stable_read_layout,
};
use rtdb_plan::Schema;
use rtdb_value::{error::Result, logical::LogicalType};

use crate::invalid;

fn admit(reservation: &mut Arc<MemoryReservation>, bytes: usize) -> Result<()> {
    let lease = crate::sole(reservation)?;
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
            crate::sole(&mut reservation)?.settle_to(base)?;
            let projection = rtdb_columnar::gather::project_columns(batch, positions, rtdb_columnar::gather::SelectionCustody::Copy, memory)?;
            let output = crate::result::column_batch(schema, memory, projection)?;
            (output.as_record_batch().schema_ref().fields().clone(), output.as_record_batch().columns().to_vec(), output.schema_reservation().cloned())
        }
    };
    let record = StructArray::try_new_with_length(fields, arrays, None, batch.len)
        .map_err(|error| invalid(crate::errors::APPLY_DOCUMENT, error.to_string()))?;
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
        let column = crate::column_at(batch, position)?;
        let owner = batch.column_reservation(position);
        let (array, field, logical, custody) = match column {
            Column::Arrow { array, field, logical } => {
                (Arc::clone(array), Arc::clone(field), logical.clone(), Arc::clone(owner))
            }
            Column::Selected(selected) => {
                if let Some(((array, field, logical, custody), rows)) = selected.contiguous_source(0..batch.len) {
                    let array = if rows.len() == array.len() {
                        Arc::clone(array)
                    } else {
                        array.slice(rows.start, rows.len())
                    };
                    (array, Arc::clone(field), logical.clone(), Arc::clone(custody.as_ref().unwrap_or(owner)))
                } else {
                    match selected.uniform_fragment_vector(0..batch.len, memory)? {
                        Some(((array, field, logical), charge)) => (array, field, logical, charge),
                        None => return Ok(None),
                    }
                }
            }
        };
        let compatible = match logical.as_ref() {
            Some(ty) => *ty != LogicalType::Nothing && stable_read_layout(ty, &field),
            None => *all_declared_layouts.get_or_insert_with(|| positions.iter().zip(schema.fields()).all(|(&position, output)| {
                let Some(column) = batch.columns.get(position) else { return false; };
                let (array, field, logical, mut rows) = match column {
                    Column::Arrow { array, field, logical } if array.len() == batch.len => (array, field, logical, 0..batch.len),
                    Column::Selected(selected) => {
                        let Some(((array, field, logical, _), rows)) = selected.contiguous_source(0..batch.len)
                            else { return false; };
                        (array, field, logical, rows)
                    }
                    _ => return false,
                };
                field.metadata().is_empty() && array.data_type() == field.data_type()
                    && (field.is_nullable() || array.null_count() == 0 || rows.all(|row| array.is_valid(row)))
                    && logical.as_ref().is_none_or(|ty| *ty == output.data_type)
                    && (plain_scalar(&output.data_type).is_some_and(copyable)
                        || matches!(field.data_type(), DataType::List(child) | DataType::FixedSizeList(child, _)
                            if captured_list_child(child)))
                    && stable_read_layout(&output.data_type, field)
                    && rtdb_columnar::to_field(field.name(), &output.data_type).is_ok_and(|declared| declared == **field)
            })),
        };
        if !compatible {
            return Ok(None);
        }
        let descriptors = array.get_array_memory_size().saturating_sub(array.get_buffer_memory_size());
        let bytes =
            descriptors.checked_add(field.size()).and_then(|bytes| bytes.checked_mul(4)).ok_or_else(size_error)?;
        admit(reservation, bytes)?;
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
        let mut scalar_arguments = Vec::new();
        for (_, expr) in arguments {
            let Expr::Column { id, data_type } = expr else { return Ok(None); };
            let Some(position) = input.schema().position(*id) else { return Ok(None); };
            let actual = &crate::field_at(input.schema(), position)?.data_type;
            if data_type.join(actual) != *data_type { return Ok(None); }
            if *id != list.id { scalar_arguments.push(position); }
        }
        for (declared, actual) in dependent.relation().schema().fields().iter().zip(dependent.schema().fields()) {
            let expected = declared.data_type.clone().maybe();
            if expected.join(&actual.data_type) != expected { return Ok(None); }
        }
        let Some(position) = input.schema().position(list.id) else { return Ok(None); };
        let schema = input.schema().concat(dependent.schema())?;
        let ordinality = ordinality.map(|field| field.name.clone());
        Ok(Some(Self { list: position, scalar_arguments, schema, predicate, ordinality }))
    }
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
}

impl Drop for BatchFilteredUnnest {
    fn drop(&mut self) {
        self.fallback.report_opens();
        if let Some(counts) = &self.counts {
            let observation = &self.fallback.observation;
            observation.add_counter(crate::trace::OperatorCounter::LeftUnnestCandidates, counts.candidates);
            observation.add_counter(crate::trace::OperatorCounter::LeftUnnestSurvivors, counts.survivors);
        }
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for BatchFilteredUnnest {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        let expressions = &self.fallback.expressions;
        let context = expressions.context.as_ref();
        let plan = &self.expansion;
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(context)?;
            if batch.len == 0 { continue; }
            if plan.scalar_arguments.iter().all(|&pos| plan.schema.fields().get(pos)
                    .is_some_and(|field| crate::unnest::compatible_unnest_argument(&batch, pos, &field.data_type)))
                && let Some((output, counts)) = crate::expressions::expand_filtered_list(&batch, plan.list, &plan.schema, &plan.predicate, plan.ordinality.as_deref(), expressions).await?
            {
                if let Some(total) = &mut self.counts {
                    total.candidates = total.candidates.saturating_add(counts.candidates);
                    total.survivors = total.survivors.saturating_add(counts.survivors);
                }
                return Ok(Some(output));
            }
            if let Some(output) = self.fallback.joined(&Arc::new(batch)).await? {
                return Ok(Some(output));
            }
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

impl ApplyReuse {
    pub fn admit(mut dependent: &Relation, outer: &Schema, arguments: &[(usize, Expr)]) -> Option<Self> {
        use rtdb_plan::{BinaryOp, TemporalFilter};
        let i64_type = LogicalType::Scalar(rtdb_value::logical::ScalarType::I64);
        let is_i64 = |ty: &LogicalType| *ty == i64_type || *ty == i64_type.clone().maybe();
        let (reuse, mut parameter) = match arguments {
            [] => (Self::Uncorrelated, None),
            [(index, Expr::Column { id, data_type })] if is_i64(data_type)
                && outer.get(*id).is_some_and(|field| field.data_type == *data_type) =>
                (Self::I64Column(outer.position(*id)?), Some(*index)),
            _ => return None,
        };
        let is_key = |predicate: &Expr, schema: &Schema, parameter: usize| {
            let Expr::Binary { op: BinaryOp::Eq, left, right } = predicate else { return false };
            [(left.as_ref(), right.as_ref()), (right.as_ref(), left.as_ref())].into_iter().any(|(key, capture)| {
                matches!(key, Expr::Column { id, data_type } if is_i64(data_type)
                    && schema.get(*id).is_some_and(|field| field.data_type == *data_type))
                    && matches!(capture, Expr::Parameter { index, data_type } if *index == parameter && is_i64(data_type))
            })
        };
        loop {
            match dependent.node() {
                RelationNode::Scan(scan) if scan.table.source().is_stored() && scan.access.is_plain()
                    && matches!(scan.valid_time, TemporalFilter::Default | TemporalFilter::All)
                    && matches!(scan.system_time, TemporalFilter::Default | TemporalFilter::All) =>
                    return match (parameter, scan.predicates.as_slice()) {
                        (None, []) => Some(reuse),
                        (Some(index), [predicate]) if is_key(predicate, dependent.schema(), index) => Some(reuse),
                        _ => None,
                    },
                RelationNode::Reference { .. } if parameter.is_none() => return Some(reuse),
                RelationNode::Filter { input, predicate } if parameter.is_some_and(|index| is_key(predicate, input.schema(), index)) => {
                    parameter = None;
                    dependent = input;
                }
                RelationNode::Project { input, expressions } | RelationNode::Rename { input, expressions, .. }
                    if expressions.iter().all(|named| matches!(named.expr, Expr::Column { .. })) => dependent = input,
                RelationNode::Sort { input, order_by } | RelationNode::SortLimit { input, order_by, offset: None, fetch: None }
                    if order_by.iter().all(|key| matches!(key.expr, Expr::Column { .. })) => dependent = input,
                _ => return None,
            }
        }
    }

    fn key(self, batch: &rtdb_columnar::ColumnBatch, row: usize) -> Option<Option<i64>> {
        use rtdb_columnar::{Cells, Raw};
        use rtdb_value::column_type::ColumnKind;
        let Self::I64Column(position) = self else { return Some(None) };
        let column = batch.columns.get(position)?;
        let Some((array, field, logical, offset)) = column.arrow_cell(row)? else { return Some(None) };
        if array.data_type() == &arrow_schema::DataType::Null { return Some(None); }
        let i64_type = LogicalType::Scalar(rtdb_value::logical::ScalarType::I64);
        if !logical.map_or_else(|| field.metadata().is_empty(), |ty| *ty == i64_type || *ty == i64_type.clone().maybe()) {
            return None;
        }
        let cells = Cells::open(array).ok()??;
        if cells.kind() != ColumnKind::Int64 { return None; }
        match cells.get(offset).ok()? {
            Some(Raw::I64(value)) => Some(Some(value)),
            Some(_) => None,
            None => Some(None),
        }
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
        if self.spans.len() == Self::KEYS { self.spans.pop_front(); }
        self.spans.push_back((key, spans));
    }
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
    comparison: Option<(Expr, Schema)>,
    reuse: Option<ApplyReuse>,
    inner_executions: Option<AtomicU64>,
    expressions: ExpressionExecution,
    observation: Arc<dyn OperatorObservation>,
}

impl BatchApplyPlan {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        dependent: Arc<EmittedRelation>, kind: ApplyKind, document_field: Option<rtdb_plan::Field>,
        comparison: Option<(Expr, Schema)>, reuse: Option<ApplyReuse>, expressions: ExpressionExecution,
        observation: Arc<dyn OperatorObservation>,
        bind: impl Fn(Arc<ColumnBatch>, usize) -> BoxFuture<BoundDependent> + Send + Sync + 'static,
    ) -> Self {
        let inner_executions = expressions.context.observes_operators().then(|| AtomicU64::new(0));
        Self { dependent, bind: Box::new(bind), kind, document_field, comparison, reuse, inner_executions, expressions, observation }
    }

    fn report_opens(&self) {
        if let Some(opens) = &self.inner_executions {
            self.observation.add_counter(
                crate::trace::OperatorCounter::InnerExecutions,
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
            let current = opens.load(Ordering::Relaxed);
            opens.store(current.saturating_add(1), Ordering::Relaxed);
        }
        open().await
    }

    fn completed(&self, rows: usize) -> Option<CompletedApplies> {
        self.reuse.filter(|_| rows > 1)
            .and_then(|reuse| CompletedApplies::new(reuse, self.expressions.context.memory()))
    }

    async fn documents(&self, batch: Arc<rtdb_columnar::ColumnBatch>, output: &rtdb_plan::Field) -> Result<rtdb_columnar::ColumnBatch> {
        use rtdb_columnar::{ApplyPages, poll_nested_batch};

        let context = self.expressions.context.as_ref();
        let memory = context.memory();
        let many = self.kind == ApplyKind::PullMany;
        let fields = self.dependent.schema().fields();
        let width = fields.len().checked_mul(256).ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Apply document fields overflow"))?;
        let _fields = memory.reserve(width)?;
        let order: BTreeMap<_, _> = fields.iter().enumerate().map(|(index, field)| (field.name.as_str(), index)).collect();
        let positions = order.values().copied().collect::<Vec<_>>();
        let schema = Schema::new(positions.iter().map(|&position| crate::field_at(self.dependent.schema(), position).cloned())
            .collect::<Result<_>>()?)?;
        let mut pages = ApplyPages::new(memory)?;
        let mut list = if many {
            let bytes = batch.len.checked_mul(32).and_then(|bytes| bytes.checked_add(4096))
                .ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Apply list offsets overflow"))?;
            let reservation = memory.reserve(bytes)?;
            let mut offsets = Vec::with_capacity(batch.len + 1);
            offsets.push(0i32);
            Some((offsets, Vec::with_capacity(batch.len), reservation))
        } else {
            None
        };
        let mut completed = self.completed(batch.len);
        for row in 0..batch.len {
            context.check_cancelled_at(row)?;
            let bound = self.bind(&batch, row).await?;
            let mut cached = completed.as_mut().and_then(|cache| Some((cache.reuse.key(&batch, row)?, cache)));
            let before = pages.len();
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(row, spans, context)?;
            } else {
                let mut input = self.open_dependent(bound.open).await?;
                let first = pages.span_count();
                while let Some(page) = poll_nested_batch(input.as_mut()).await? {
                    if page.len == 0 { continue; }
                    page.validate_readable(context)?;
                    crate::admit_matches(!many, pages.len() - before, page.len)?;
                    pages.end_after(page.len)?;
                    let doc = document_batch(&page, &positions, &schema, memory)?;
                    pages.push(row, Some(doc))?;
                }
                if let Some((key, cache)) = cached {
                    cache.remember(key, first..pages.span_count());
                }
            }
            let found = before < pages.len();
            if let Some((offsets, valid, _)) = &mut list {
                offsets.push(pages.len() as i32);
                valid.push(found);
            } else if !found {
                pages.push(row, None)?;
            }
        }
        drop(completed);
        context.check_cancelled()?;
        let mut batch = Arc::try_unwrap(batch).map_err(|_| invalid(crate::errors::APPLY_INPUT, "Apply document input remains borrowed"))?;
        if let Some((offsets, valid, reservation)) = list {
            pages.append_lists(&mut batch, offsets, valid, &output.name, &output.data_type, reservation, memory)?;
        } else {
            let (column, charge) = pages.dependent_column(0, memory)?;
            batch.append_column(column, charge, memory)?;
        }
        Ok(batch)
    }

    async fn joined(&self, batch: &Arc<rtdb_columnar::ColumnBatch>) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        use rtdb_columnar::{ApplyPages, poll_nested_batch};
        let context = self.expressions.context.as_ref();
        let mut pages = ApplyPages::new(context.memory())?;
        let single = matches!(self.kind, ApplyKind::Single | ApplyKind::Scalar);
        let mut completed = self.completed(batch.len);
        for source_row in 0..batch.len {
            context.check_cancelled_at(source_row)?;
            let bound = self.bind(batch, source_row).await?;
            let mut cached = completed.as_mut().and_then(|cache| Some((cache.reuse.key(batch, source_row)?, cache)));
            if let Some(spans) = cached.as_mut().and_then(|(key, cache)| cache.lookup(*key)) {
                drop(bound);
                pages.repeat(source_row, spans, context)?;
                continue;
            }
            let mut cursor = self.open_dependent(bound.open).await?;
            let before = pages.len();
            let first = pages.span_count();
            while let Some(output) = poll_nested_batch(cursor.as_mut()).await? {
                if output.len == 0 { continue; }
                output.validate_readable(context)?;
                crate::admit_matches(single, pages.len() - before, output.len)?;
                pages.push(source_row, Some(output))?;
            }
            if pages.len() == before && (self.kind == ApplyKind::Left || single) { pages.push(source_row, None)?; }
            if let Some((key, cache)) = cached {
                cache.remember(key, first..pages.span_count());
            }
        }
        drop(completed);
        if pages.len() == 0 { return Ok(None); }
        pages.joined(batch, self.dependent.schema().len(), context).map(Some)
    }
}

impl Drop for BatchApply {
    fn drop(&mut self) {
        self.plan.report_opens();
    }
}

#[async_trait]
impl rtdb_columnar::BatchCursor for BatchApply {
    async fn next_batch(&mut self) -> Result<Option<rtdb_columnar::ColumnBatch>> {
        use rtdb_columnar::Column;
        let plan = &self.plan;
        let context = plan.expressions.context.as_ref();
        let memory = context.memory();
        loop {
            context.check_cancelled()?;
            let Some(batch) = rtdb_columnar::poll_nested_batch(self.input.as_mut()).await? else { return Ok(None); };
            batch.validate_readable(context)?;
            let batch = Arc::new(batch);
            if let Some(field) = &plan.document_field { return plan.documents(batch, field).await.map(Some); }
            if matches!(plan.kind, ApplyKind::Inner | ApplyKind::Left | ApplyKind::Single | ApplyKind::Scalar) {
                if let Some(output) = plan.joined(&batch).await? { return Ok(Some(output)); }
                continue;
            }
            let row_bytes = std::mem::size_of::<bool>() + std::mem::size_of::<Option<bool>>() + 1;
            let bytes = batch.len.checked_mul(row_bytes).and_then(|bytes| bytes.checked_add(512))
                .ok_or_else(|| invalid(crate::errors::ROW_SIZE, "Apply output allocation overflow"))?;
            let reservation = memory.reserve(bytes)?;
            let mut selected = Vec::with_capacity(batch.len);
            let mut marks = Vec::with_capacity(batch.len);
            for position in 0..batch.len {
                context.check_cancelled_at(position)?;
                if let Some((comparison, schema)) = &plan.comparison {
                    let bound = plan.bind(&batch, position).await?;
                    let dependent = plan.open_dependent(bound.open).await?;
                    let mark = crate::mark::correlated_batch_mark(&batch, position, dependent, comparison, schema, &bound.expressions).await?;
                    marks.push(mark);
                    continue;
                }
                let mut cursor = plan.dependent_batches(&batch, position).await?;
                let mut first = None;
                while let Some(page) = rtdb_columnar::poll_nested_batch(cursor.as_mut()).await? {
                    if page.len > 0 { page.validate_readable(context)?; first = Some(page); break; }
                }
                match plan.kind {
                    ApplyKind::Semi | ApplyKind::Anti => selected.push(first.is_some() == (plan.kind == ApplyKind::Semi)),
                    ApplyKind::Exists => marks.push(Some(first.is_some())),
                    ApplyKind::Mark => marks.push(apply_batch_mark(&mut cursor, first, context).await?),
                    _ => return Err(crate::broken("A joining apply reached the marking path")),
                }
            }
            let mut batch = Arc::try_unwrap(batch).map_err(|_| invalid(crate::errors::APPLY_INPUT, "Apply input remains borrowed"))?;
            if matches!(plan.kind, ApplyKind::Semi | ApplyKind::Anti) {
                if !selected.iter().any(|keep| *keep) { continue; }
                return batch.select(&selected, memory).map(Some);
            }
            let array = Arc::new(arrow_array::BooleanArray::from(marks));
            let ty = LogicalType::Scalar(rtdb_value::logical::ScalarType::Bool);
            let ty = if plan.kind == ApplyKind::Mark { ty.maybe() } else { ty };
            let field = Arc::new(rtdb_columnar::to_field("mark", &ty)?);
            batch.append_column(Column::Arrow { array, field, logical: Some(ty) }, reservation, memory)?;
            return Ok(Some(batch));
        }
    }
}

async fn apply_batch_mark(cursor: &mut rtdb_columnar::BoxBatchCursor, mut next: Option<rtdb_columnar::ColumnBatch>, context: &dyn ExpressionContext) -> Result<Option<bool>> {
    use crate::ScalarKey;
    let mut mark = Some(false);
    while let Some(page) = next {
        page.validate_readable(context)?;
        for row in 0..page.len {
            context.check_cancelled_at(row)?;
            let column = page.columns.first().ok_or_else(|| invalid(crate::errors::MARK_TYPE, "Mark comparison must return Boolean or null"))?;
            match column.arrow_cell(row).and_then(ScalarKey::read) {
                Some(ScalarKey::Bool(true)) => return Ok(Some(true)),
                Some(ScalarKey::Bool(false)) => continue,
                Some(ScalarKey::Null) => mark = None,
                _ => {
                    let _cell = context.memory().reserve(column.bound(row)?)?;
                    match column.value(row)? {
                        Value::Bool(true) => return Ok(Some(true)),
                        Value::Bool(false) => (),
                        Value::Null | Value::Undefined => mark = None,
                        _ => return Err(invalid(crate::errors::MARK_TYPE, "Mark comparison must return Boolean or null")),
                    }
                }
            }
        }
        next = rtdb_columnar::poll_nested_batch(cursor.as_mut()).await?;
    }
    Ok(mark)
}

