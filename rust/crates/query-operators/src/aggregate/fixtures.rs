use std::sync::Arc;

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use {rtdb_budget::allocation::AllocationScope as EvaluationScope, rtdb_eval::Program};
use rtdb_plan::{EmissionMode, Expr, Relation, RelationNode, Schema, SortExpr};
use rtdb_columnar::{BatchWork, ColumnBatch, PredicateSelection};
use rtdb_eval::parameters::BoundParameters;
use crate::{expression_execution::{ExpressionContext, ExpressionExecution, OuterRows}, expressions::admitted_predicate_selection, spill::{SpillFile, SpillReader, SpillRegion, SpillWriter}};
use rtdb_value::{error::{Anomaly, Result}, instant_text::Instant, logical::LogicalType, timestamp::Timestamp, value::Value};
use tokio_util::sync::CancellationToken;

use crate::keys::KeyWork;
use crate::{AggregateTypes, sort::{RunFile, RunReader, RunWriter, SortOptions, SortWork, sort_size_error}};
use super::{AggregateSchema, AggregateWork};

pub(crate) struct TestOptions {
    pub batch_rows: usize,
    pub sort_memory_bytes: usize,
}
impl Default for TestOptions {
    fn default() -> Self {
        Self { batch_rows: 1024, sort_memory_bytes: 64 << 20 }
    }
}

pub(crate) struct TestContext {
    pub memory: Arc<MemoryBudget>,
    pub timezone: String,
    session: Arc<rtdb_lang::SessionEnv>,
    instant: rtdb_lang::StatementInstant,
    options: TestOptions,
    spill: Arc<SpillRegion>,
    cancellation: CancellationToken,
    owner: CancellationToken,
}
impl TestContext {
    pub fn spill_peak_bytes(&self) -> u64 { self.spill.peak_bytes() }
    #[track_caller]
    pub fn spill_release(&self) -> impl std::future::Future<Output = ()> + '_ {
        let caller = std::panic::Location::caller();
        async move {
            let released = tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while self.spill.retained_bytes() != 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(1)).await;
                }
            }).await;
            assert!(released.is_ok(), "{caller}: spill files still hold {} bytes", self.spill.retained_bytes());
        }
    }
}
impl BatchWork for TestContext {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.memory }
    fn check_cancelled(&self) -> Result<()> {
        if self.cancellation.is_cancelled() || self.owner.is_cancelled() {
            return Err(Anomaly::from_code(crate::errors::QUERY_CANCELLED, "Query execution was cancelled"));
        }
        Ok(())
    }
}
impl ExpressionContext for TestContext {
    fn session_env(&self) -> &rtdb_lang::SessionEnv { &self.session }
    fn statement_instant(&self) -> rtdb_lang::StatementInstant { self.instant }
    fn current_time(&self) -> Instant { self.instant.as_instant() }
    fn timezone(&self) -> &str { &self.timezone }
    fn catalog(&self) -> Option<&dyn rtdb_lang::PgCatalogLookup> { None }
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
            memory: Arc::clone(&memory), timezone: "UTC".into(),
            session: crate::expressions::fixtures::test_session_env("UTC"),
            instant: rtdb_lang::StatementInstant::pinned(Timestamp(0).into()),
            options,
            spill: Arc::new(SpillRegion::new(u64::MAX).unwrap()),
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
        rtdb_lang::sql_eq_in_timezone(left, right, self.timezone(), scope)
    }
}
#[async_trait]
impl AggregateWork for TestExecution {
    fn parameter(&self, index: usize) -> Result<Option<&Value>> { self.expressions.parameters.get(index) }
    fn sort_options(&self) -> SortOptions {
        let options = &self.context.options;
        SortOptions { batch_rows: options.batch_rows,
            memory_bytes: options.sort_memory_bytes, top_k_rows: 12_800 }
    }
    fn spill_access(&self) -> crate::spill::SpillAccess {
        crate::spill::SpillAccess::new(Arc::clone(&self.context.spill),
            [self.context.cancellation.clone(), self.context.owner.clone()])
    }
    fn sort_work(&self) -> Arc<dyn SortWork> { Arc::new(self.clone()) }
    fn filter_selection(&self, batch: &ColumnBatch, filter: &Program) -> Result<PredicateSelection> {
        admitted_predicate_selection(batch, &self.expressions, filter)
    }
    async fn evaluate_constant(&self, scope: &EvaluationScope, expression: &Expr) -> Result<Value> {
        self.expressions.evaluate(scope, expression, &Schema::default(), &[]).await
    }
}
#[async_trait::async_trait]
impl SortWork for TestExecution {
    fn options(&self) -> SortOptions { self.sort_options() }
    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>> {
        let mut bound = rtdb_plan::schema_allocation_bound(schema)?;
        for order in order { bound = bound.checked_add(rtdb_plan::expression_allocation_bound(&order.expr)?).ok_or_else(sort_size_error)?; }
        let scope = self.scope()?;
        scope.reserve(bound.checked_mul(16).and_then(|n| n.checked_add(4096)).ok_or_else(sort_size_error)?)?;
        Ok(order.iter().map(|order| order.expr.data_type()).collect())
    }
    async fn create_run(&self) -> Result<Box<dyn RunWriter>> {
        Ok(Box::new(TestWriter { writer: self.context.spill.create(self.context.memory()).await?, context: Arc::clone(&self.context) }))
    }
}

struct TestWriter { writer: SpillWriter, context: Arc<TestContext> }
#[async_trait::async_trait]
impl RunWriter for TestWriter {
    async fn write_columns(&mut self, batch: ColumnBatch, schema: Arc<Schema>) -> Result<()> {
        self.writer.write_columns(batch, schema, &self.context.memory).await
    }
    async fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>> {
        let Self { writer, context } = *self;
        Ok(Box::new(TestRun { file: writer.finish().await?, context }))
    }
}
struct TestRun { file: Arc<SpillFile>, context: Arc<TestContext> }
#[async_trait::async_trait]
impl RunFile for TestRun {
    async fn reader(&self) -> Result<Box<dyn RunReader>> {
        let reader = self.file.reader(Arc::clone(&self.context.memory),
            [self.context.cancellation.clone(), self.context.owner.clone()]).await?;
        Ok(Box::new(TestReader(reader)))
    }
}
struct TestReader(SpillReader);
#[async_trait::async_trait]
impl RunReader for TestReader {
    async fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> { self.0.read_columns(width).await }
}

// Unit tests link their own aggregate crate instance. Re-derive its types
// from the emitted input types before passing them to the local cursor.
pub(crate) struct EmittedRelation {
    runtime: Arc<crate::EmittedRelation>,
    types: Vec<AggregateTypes>,
}
impl EmittedRelation {
    pub fn derive(relation: Arc<Relation>, parameters: &[LogicalType], memory: &Arc<MemoryBudget>) -> Result<Arc<Self>> {
        Self::emit(relation, parameters, memory, EmissionMode::Execution)
    }
    pub fn emit(relation: Arc<Relation>, parameters: &[LogicalType], memory: &Arc<MemoryBudget>, mode: EmissionMode) -> Result<Arc<Self>> {
        let runtime = crate::EmittedRelation::emit(rtdb_plan::PhysicalNode::lower(Arc::clone(&relation)), parameters, memory, mode)?;
        let RelationNode::Aggregate { aggregates, groups, .. } = relation.node() else { unreachable!("the fixture emits an aggregate") };
        let types = runtime.aggregates()?.iter().zip(aggregates).map(|(ty, expression)|
            crate::reduction::aggregate_types(expression, ty.input().clone(), groups.is_empty(), mode)).collect::<Result<_>>()?;
        Ok(Arc::new(Self { runtime, types }))
    }
}
impl AggregateSchema for EmittedRelation {
    fn schema(&self) -> &Schema { self.runtime.schema() }
    fn aggregates(&self) -> Result<&[AggregateTypes]> { Ok(&self.types) }
}
