use std::sync::Arc;

use rtdb_plan::{Schema, SortExpr};
use rtdb_columnar::ColumnBatch;

use super::super::keys::KeyWork;
use {rtdb_storage_encoding::logical::LogicalType, rtdb_value::error::Result};

#[derive(Clone, Copy)]
pub struct SortOptions {
    pub batch_rows: usize,
    pub memory_bytes: usize,
    pub top_k_rows: usize,
}

#[async_trait::async_trait]
pub trait SortWork: KeyWork + Send {
    fn options(&self) -> SortOptions;
    fn declared_key_types(&self, schema: &Schema, order: &[SortExpr]) -> Result<Vec<LogicalType>>;
    async fn create_run(&self) -> Result<Box<dyn RunWriter>>;
}

#[async_trait::async_trait]
pub trait RunWriter: Send {
    async fn write_columns(&mut self, batch: ColumnBatch, schema: Arc<Schema>) -> Result<()>;
    async fn finish(self: Box<Self>) -> Result<Box<dyn RunFile>>;
}

#[async_trait::async_trait]
pub trait RunFile: Send + Sync {
    async fn reader(&self) -> Result<Box<dyn RunReader>>;
}

#[async_trait::async_trait]
pub trait RunReader: Send {
    async fn read_columns(&mut self, width: usize) -> Result<Option<ColumnBatch>>;
}
