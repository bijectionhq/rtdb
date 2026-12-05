use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use {rtdb_budget::allocation::AllocationScope as EvaluationScope, rtdb_expr::{ExpressionInvocation, ExpressionRow}};
use rtdb_plan::{EmissionMode, Expr, Relation, RelationNode, Schema, SortExpr};
use rtdb_query_columnar::{BatchWork, ColumnBatch, PredicateSelection};
use rtdb_query_functions::parameters::BoundParameters;
use rtdb_query_operators::{expression_execution::{ExpressionContext, ExpressionExecution, OuterRows}, expressions::{BatchRow, aggregate_selection}, spill::{SpillFile, SpillReader, SpillRegion, SpillWriter}};
use {
    rtdb_value::{error::{Anomaly, AnomalyCategory, Result}, instant_text::Instant, logical::LogicalType, timestamp::Timestamp, value::Value},
    crate::object_sort::ObjectSort,
};
use tokio_util::sync::CancellationToken;

use rtdb_query_columnar::keys::KeyWork;
use crate::{AggregateTypes, sort::{RunFile, RunReader, RunWriter, SortOptions, SortWork, sort_size_error}};
use super::{AggregateSchema, AggregateWork};

pub(crate) struct TestOptions {
    pub batch_rows: usize,
    pub sort_memory_bytes: usize,
    pub object_sort: ObjectSort,
}
impl Default for TestOptions {
    fn default() -> Self {
        Self { batch_rows: 1024, sort_memory_bytes: 64 << 20, object_sort: ObjectSort::default() }
    }
}

pub(crate) struct TestContext {
    pub memory: Arc<MemoryBudget>,
    pub timezone: String,
    options: TestOptions,
    spill: Arc<SpillRegion>,
    cancellation: CancellationToken,
    owner: CancellationToken,
}
impl TestContext {
    pub fn spill_peak_bytes(&self) -> u64 { self.spill.peak_bytes() }
    pub fn spill_bytes(&self) -> u64 { self.spill.retained_bytes() }
}
impl BatchWork for TestContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() || self.owner.is_cancelled() {
            return Err(Anomaly::new(AnomalyCategory::Interrupted, "xtdb/query-cancelled", "Query execution was cancelled"));
        }
        Ok(())
    }
}
impl ExpressionContext for TestContext {
    fn current_time(&self) -> Instant { Timestamp(0).into() }
    fn timezone(&self) -> &str { &self.timezone }
    fn catalog(&self) -> Option<&dyn rtdb_expr::PgCatalogLookup> { None }
    fn snapshot_token(&self) -> Option<&str> { None }
    fn cancellation(&self) -> &CancellationToken { &self.cancellation }
    fn owner_cancellation(&self) -> &CancellationToken { &self.owner }
    fn observes_operators(&self) -> bool { false }
}

#[derive(Clone)]
pub(crate) struct TestExecution {
    pub context: Arc<TestContext>,
    pub expressions: ExpressionExecution,
}
impl TestExecution {
    pub fn new(options: TestOptions, bytes: usize) -> Self {
        let memory = MemoryBudget::new(bytes);
        let context = Arc::new(TestContext {
            memory: Arc::clone(&memory), timezone: "UTC".into(), options,
            spill: Arc::new(SpillRegion::for_storage(u64::MAX, false, &rtdb_unit_store::spill::LocalSpillStorage)),
            cancellation: CancellationToken::new(), owner: CancellationToken::new(),
        });
        Self { expressions: ExpressionExecution { context: context.clone(),
            parameters: Arc::new(BoundParameters::infer(Vec::new(), &memory).unwrap()),
            outer: OuterRows::empty(&memory).unwrap() }, context }
    }
}
impl BatchWork for TestExecution {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.context.check_cancelled() }
}
impl KeyWork for TestExecution {
    fn timezone(&self) -> &str { &self.context.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_expr::sql_eq_in_timezone(left, right, self.timezone(), scope)
    }
}
#[async_trait]
impl AggregateWork for TestExecution {
    fn parameter(&self, index: usize) -> Result<Option<&Value>> { self.expressions.parameters.get(index) }
    fn sort_options(&self) -> SortOptions {
        let options = &self.context.options;
        SortOptions { algorithm: options.object_sort, batch_rows: options.batch_rows,
            memory_bytes: options.sort_memory_bytes, top_k_rows: 12_800 }
    }
    fn sort_work(&self) -> Arc<dyn SortWork> { Arc::new(self.clone()) }
    fn expression_type(&self, scope: &EvaluationScope, expression: &Expr, schema: &Schema) -> Result<LogicalType> {
        self.expressions.expression_type(scope, expression, schema)
    }
    fn prepare_expression<'a>(&self, expression: &'a Expr, schema: &'a Schema, scope: &EvaluationScope) -> Result<ExpressionInvocation<'a>> {
        self.expressions.prepare_expression(expression, schema, scope)
    }
    fn select_predicate(&self, batch: &ColumnBatch, predicate: &Expr, schema: &Schema, scope: &EvaluationScope) -> Result<Option<PredicateSelection>> {
        aggregate_selection(&self.expressions, batch, predicate, schema, scope)
    }
    async fn evaluate_constant(&self, scope: &EvaluationScope, expression: &Expr) -> Result<Value> {
        self.expressions.evaluate(scope, expression, &Schema::default(), &[]).await
    }
    async fn evaluate_filter_row(&self, scope: &EvaluationScope, invocation: &ExpressionInvocation<'_>, batch: &ColumnBatch, row: usize) -> Result<Value> {
        let input = BatchRow { batch, row, admit_dates: false };
        self.expressions.evaluate_invocation_row(scope, invocation, ExpressionRow::Borrowed(&input)).await
    }
}
impl SortWork for TestExecution {
    fn options(&self) -> SortOptions { self.sort_options() }
    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>> {
        let mut bound = rtdb_plan::schema_allocation_bound(schema)?;
        for order in order { bound = bound.checked_add(rtdb_plan::expression_allocation_bound(&order.expr)?).ok_or_else(sort_size_error)?; }
        let scope = self.scope()?;
        scope.reserve(bound.checked_mul(16).and_then(|n| n.checked_add(4096)).ok_or_else(sort_size_error)?)?;
        order.iter().map(|order| self.expression_type(&scope, &order.expr, schema)).collect()
    }
    fn create_run(&self) -> Result<Box<dyn RunWriter>> {
        Ok(Box::new(TestWriter { writer: self.context.spill.create()?, context: Arc::clone(&self.context) }))
    }
}

struct TestWriter { writer: SpillWriter, context: Arc<TestContext> }
impl RunWriter for TestWriter {
    fn write_columns(&mut self, batch: &ColumnBatch, schema: &Schema) -> Result<()> {
        self.writer.write_columns(batch, schema, &self.context.memory)
    }
    fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>> {
        let Self { writer, context } = *self;
        Ok(Box::new(TestRun { file: writer.finish()?, context }))
    }
}
struct TestRun { file: Arc<SpillFile>, context: Arc<TestContext> }
impl RunFile for TestRun {
    fn reader(&self) -> Result<Box<dyn RunReader>> {
        let reader = self.file.reader(Arc::clone(&self.context.memory),
            [self.context.cancellation.clone(), self.context.owner.clone()])?;
        Ok(Box::new(TestReader(reader)))
    }
}
struct TestReader(SpillReader);
impl RunReader for TestReader {
    fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> { self.0.read_columns(width) }
}

// Unit tests link their own aggregate crate instance. Re-derive its types
// from the emitted input types before passing them to the local cursor.
pub(crate) struct EmittedRelation {
    runtime: Arc<rtdb_query_operators::EmittedRelation>,
    types: Vec<AggregateTypes>,
}
impl EmittedRelation {
    pub fn derive(relation: Arc<Relation>, parameters: &[LogicalType], memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::emit(relation, parameters, memory, EmissionMode::Execution)
    }
    pub fn emit(relation: Arc<Relation>, parameters: &[LogicalType], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<Self>> {
        let runtime = rtdb_query_operators::EmittedRelation::emit(rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), parameters, memory, mode)?;
        let RelationNode::Aggregate { aggregates, groups, .. } = relation.node() else { unreachable!("the fixture emits an aggregate") };
        let types = runtime.aggregates()?.iter().zip(aggregates).map(|(ty, expression)|
            AggregateTypes::derive(expression, ty.input().clone(), groups.is_empty(), mode)).collect::<Result<_>>()?;
        Ok(Arc::new(Self { runtime, types }))
    }
}
impl AggregateSchema for EmittedRelation {
    fn schema(&self) -> &Schema { self.runtime.schema() }
    fn aggregates(&self) -> Result<&[AggregateTypes]> { Ok(&self.types) }
}
