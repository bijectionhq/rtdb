use std::sync::Arc;
use rtdb_unit_store::cache::BufferPool;

/// The file capability of one captured placement.
#[derive(Clone)]
pub struct DatabaseFiles(Arc<BufferPool>);

impl From<Arc<BufferPool>> for DatabaseFiles {
    fn from(buffers: Arc<BufferPool>) -> Self {
        Self(buffers)
    }
}

impl DatabaseFiles {
    /// Supplies files to a query or resolution engine at its existing typed entry point.
    pub fn engine_files(&self) -> &Arc<BufferPool> {
        &self.0
    }
}
