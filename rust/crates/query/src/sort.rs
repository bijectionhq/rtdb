use std::sync::Arc;

use rtdb_budget::memory::MemoryBudget;
use rtdb_plan::{Schema, SortExpr};
use rtdb_query_columnar::{BatchWork, ColumnBatch};
use rtdb_query_aggregate::sort::sort_size_error;
use rtdb_query_aggregate::sort::{RunFile, RunReader, RunWriter, SortOptions, SortWork};
use rtdb_value::{logical::LogicalType, error::Result};

use crate::{QueryContext, context::Execution};
use rtdb_query_operators::spill::{SpillFile, SpillWriter};

pub(crate) struct SortRuntime(Execution);

impl SortRuntime {
    pub(crate) fn new(execution: Execution) -> Arc<Self> { Arc::new(Self(execution)) }
}

impl BatchWork for SortRuntime {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.0.context.check_cancelled() }
}

impl rtdb_query_columnar::keys::KeyWork for SortRuntime {
    fn timezone(&self) -> &str { &self.0.context.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_query_columnar::keys::KeyWork::compare_key_values(self.0.context.as_ref(), left, right, scope)
    }
}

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
        order.iter().map(|order| self.0.expression_type(&scope, &order.expr, schema)).collect()
    }

    fn create_run(&self) -> Result<Box<dyn RunWriter>> {
        let writer = self.0.context.spill.create()?;
        Ok(Box::new(SortWriter { writer, context: Arc::clone(&self.0.context) }))
    }
}

struct SortWriter {
    writer: SpillWriter,
    context: Arc<QueryContext>,
}

impl RunWriter for SortWriter {
    fn write_columns(&mut self, batch: &ColumnBatch, schema: &Schema) -> Result<()> {
        self.writer.write_columns(batch, schema, &self.context.memory)
    }

    fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>> {
        let Self { writer, context } = *self;
        Ok(Box::new(SortRun { file: writer.finish()?, context }))
    }
}

struct SortRun {
    file: Arc<SpillFile>,
    context: Arc<QueryContext>,
}

impl RunFile for SortRun {
    fn reader(&self) -> Result<Box<dyn RunReader>> {
        Ok(Box::new(self.context.spill_reader(&self.file)?))
    }
}

#[cfg(test)]
mod object_sort_tests;

impl rtdb_query_columnar::keys::KeyWork for Execution {
    fn timezone(&self) -> &str { &self.context.timezone }
    fn compare_key_values(&self, left: &rtdb_value::value::Value, right: &rtdb_value::value::Value, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<bool>> {
        rtdb_query_columnar::keys::KeyWork::compare_key_values(self.context.as_ref(), left, right, scope)
    }
}

#[async_trait::async_trait]
impl rtdb_query_aggregate::cursor::AggregateWork for Execution {
    fn parameter(&self, index: usize) -> Result<Option<&rtdb_value::value::Value>> {
        self.parameters.get(index)
    }

    fn sort_options(&self) -> SortOptions {
        sort_options(&self.context.options)
    }

    fn sort_work(&self) -> Arc<dyn SortWork> { SortRuntime::new(self.clone()) }

    fn expression_type(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr, schema: &Schema)
        -> Result<LogicalType> { self.expression_type(scope, expression, schema) }

    fn prepare_expression<'a>(&self, expression: &'a rtdb_plan::Expr, schema: &'a Schema, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<rtdb_expr::ExpressionInvocation<'a>> { self.prepare_expression(expression, schema, scope) }

    fn select_predicate(&self, batch: &ColumnBatch, predicate: &rtdb_plan::Expr, schema: &Schema, scope: &rtdb_budget::allocation::AllocationScope)
        -> Result<Option<rtdb_query_columnar::PredicateSelection>> {
        rtdb_query_operators::expressions::aggregate_selection(&self.expressions(), batch, predicate, schema, scope)
    }

    async fn evaluate_constant(&self, scope: &rtdb_budget::allocation::AllocationScope, expression: &rtdb_plan::Expr) -> Result<rtdb_value::value::Value> {
        self.evaluate(scope, expression, &Schema::default(), &[]).await
    }

    async fn evaluate_filter_row(&self, scope: &rtdb_budget::allocation::AllocationScope, invocation: &rtdb_expr::ExpressionInvocation<'_>,
        batch: &ColumnBatch, row: usize) -> Result<rtdb_value::value::Value> {
        let input = rtdb_query_operators::expressions::BatchRow { batch, row, admit_dates: false };
        self.evaluate_invocation_row(scope, invocation, rtdb_expr::ExpressionRow::Borrowed(&input)).await
    }
}

pub(crate) fn sort_options(options: &crate::QueryOptions) -> SortOptions {
    SortOptions { algorithm: options.object_sort, batch_rows: options.batch_rows,
        memory_bytes: options.sort_memory_bytes, top_k_rows: options.top_k_rows }
}
