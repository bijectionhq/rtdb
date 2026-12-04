use std::sync::Arc;

use rtdb_columnar::MemoryBudget;
use rtdb_plan::{Schema, SortExpr};
use rtdb_query_columnar::{BatchWork, ColumnBatch};
use rtdb_query_operators::sort_size_error;
use rtdb_query_sort::{RunFile, RunReader, RunWriter, SortOptions, SortWork};
use rtdb_types::{LogicalType, Result};

use crate::{QueryContext, context::Execution, spill::{SpillFile, SpillReader, SpillWriter}};

pub(crate) struct SortRuntime(Execution);

impl SortRuntime {
    pub(crate) fn new(execution: Execution) -> Arc<Self> { Arc::new(Self(execution)) }
}

impl BatchWork for SortRuntime {
    fn memory(&self) -> &Arc<MemoryBudget> { &self.0.context.memory }
    fn check_cancelled(&self) -> Result<()> { self.0.context.check_cancelled() }
}

impl SortWork for SortRuntime {
    fn options(&self) -> SortOptions {
        let options = &self.0.context.options;
        SortOptions {
            algorithm: options.object_sort,
            batch_rows: options.batch_rows,
            memory_bytes: options.sort_memory_bytes,
            top_k_rows: options.top_k_rows,
        }
    }

    fn timezone(&self) -> &str { &self.0.context.timezone }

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
        Ok(Box::new(self.file.reader(&self.context)?))
    }
}

impl RunReader for SpillReader {
    fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>> {
        SpillReader::read_columns(self, width)
    }
}

#[cfg(test)]
mod object_sort_tests;
