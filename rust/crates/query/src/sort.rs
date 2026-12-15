use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Schema, SortExpr};
use rtdb_columnar::{BatchWork, ColumnBatch};
use rtdb_query_operators::sort::sort_size_error;
use rtdb_query_operators::sort::{RunFile, RunReader, RunWriter, SortOptions, SortWork};
use rtdb_value::{logical::LogicalType, error::Result};

use crate::{QueryContext, execution::Execution};
use rtdb_query_operators::spill::{SpillFile, SpillWriter};

pub(crate) struct SortRuntime(Execution);

impl SortRuntime {
    pub(crate) fn new(execution: Execution) -> Arc<Self> { Arc::new(Self(execution)) }
}

impl BatchWork for SortRuntime {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.0.context.check_cancelled() }
}

impl rtdb_query_operators::keys::KeyWork for SortRuntime {
    fn timezone(&self) -> &str { &self.0.context.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_query_operators::keys::KeyWork::compare_key_values(self.0.context.as_ref(), left, right, scope)
    }
}

#[async_trait::async_trait]
impl SortWork for SortRuntime {
    fn options(&self) -> SortOptions {
        sort_options(&self.0.context.options)
    }

    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>> {
        let mut bound = rtdb_plan::schema_allocation_bound(schema)?;
        for order in order { bound = bound.checked_add(rtdb_plan::expression_allocation_bound(&order.expr)?).ok_or_else(sort_size_error)?; }
        for ty in self.0.parameters.types() { bound = bound.checked_add(ty.retained_bytes()?).ok_or_else(sort_size_error)?; }
        for schema in self.0.outer.schemas() { bound = bound.checked_add(rtdb_plan::schema_allocation_bound(schema)?).ok_or_else(sort_size_error)?; }
        let scope = self.0.scope()?;
        scope.reserve(bound.checked_mul(16).and_then(|n| n.checked_add(4096)).ok_or_else(sort_size_error)?)?;
        Ok(order.iter().map(|order| order.expr.data_type()).collect())
    }

    async fn create_run(&self) -> Result<Box<dyn RunWriter>> {
        let writer = self.0.context.spill.create(&self.0.context.memory).await?;
        Ok(Box::new(SortWriter { writer, context: Arc::clone(&self.0.context) }))
    }
}

struct SortWriter {
    writer: SpillWriter,
    context: Arc<QueryContext>,
}

#[async_trait::async_trait]
impl RunWriter for SortWriter {
    async fn write_columns(&mut self, batch: ColumnBatch, schema: Arc<Schema>) -> Result<()> {
        self.writer.write_columns(batch, schema, &self.context.memory).await
    }

    async fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>> {
        let Self { writer, context } = *self;
        Ok(Box::new(SortRun { file: writer.finish().await?, context }))
    }
}

struct SortRun {
    file: Arc<SpillFile>,
    context: Arc<QueryContext>,
}

#[async_trait::async_trait]
impl RunFile for SortRun {
    async fn reader(&self) -> Result<Box<dyn RunReader>> {
        Ok(Box::new(self.context.spill_reader(&self.file).await?))
    }
}

#[cfg(test)]
mod object_sort_tests;

impl rtdb_query_operators::keys::KeyWork for Execution {
    fn timezone(&self) -> &str { &self.context.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_query_operators::keys::KeyWork::compare_key_values(self.context.as_ref(), left, right, scope)
    }
}

#[async_trait::async_trait]
impl rtdb_query_operators::aggregate::AggregateWork for Execution {
    fn parameter(&self, index: usize) -> Result<Option<&rtdb_value::value::Value>> {
        self.parameters.get(index)
    }

    fn sort_options(&self) -> SortOptions {
        sort_options(&self.context.options)
    }

    fn sort_work(&self) -> Arc<dyn SortWork> { SortRuntime::new(self.clone()) }

    fn spill_access(&self) -> rtdb_query_operators::spill::SpillAccess { self.context.spill_access() }

    fn filter_selection(&self, batch: &ColumnBatch, filter: &rtdb_eval::Program) -> Result<rtdb_columnar::PredicateSelection> {
        rtdb_query_operators::expressions::admitted_predicate_selection(batch, &self.expressions(), filter)
    }

    async fn evaluate_constant(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr) -> Result<rtdb_value::value::Value> {
        self.evaluate(scope, expression, &Schema::default(), &[]).await
    }
}

pub(crate) fn sort_options(options: &crate::QueryOptions) -> SortOptions {
    SortOptions { batch_rows: options.batch_rows,
        memory_bytes: options.sort_memory_bytes, top_k_rows: options.top_k_rows }
}
