use rtdb_plan::{Schema, SortExpr};
use rtdb_query_columnar::{BatchWork, ColumnBatch};
use rtdb_types::{LogicalType, ObjectSort, Result};

#[derive(Clone, Copy)]
pub struct SortOptions {
    pub algorithm: ObjectSort,
    pub batch_rows: usize,
    pub memory_bytes: usize,
    pub top_k_rows: usize,
}

pub trait SortWork: BatchWork + Send {
    fn options(&self) -> SortOptions;
    fn timezone(&self) -> &str;
    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>>;
    fn create_run(&self) -> Result<Box<dyn RunWriter>>;
}

pub trait RunWriter: Send {
    fn write_columns(&mut self, batch: &ColumnBatch, schema: &Schema) -> Result<()>;
    fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>>;
}

pub trait RunFile: Send + Sync {
    fn reader(&self) -> Result<Box<dyn RunReader>>;
}

pub trait RunReader: Send {
    fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>>;
}
