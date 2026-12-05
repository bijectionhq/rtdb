use std::sync::Arc;

use rtdb_format::log::proto::{ArtefactRecord, SearchRun};
use rtdb_unit_store::cache::BufferPool;
use {rtdb_value::{id::Iid, error::Result, timestamp::Timestamp}, rtdb_budget::memory::MemoryBudget, rtdb_columnar::object_keys::TableSlug};

/// Content inspection of persisted search files during erasure.
#[async_trait::async_trait]
pub trait SearchAudit: Send + Sync {
    fn record_reveals_values(&self, record: &ArtefactRecord) -> bool;

    /// Visits every version in the run and returns the number of document pages read.
    async fn visit_run_versions(
        &self, storage: &Arc<BufferPool>, memory: &Arc<MemoryBudget>, slug: &TableSlug, run: &SearchRun,
        visit: &mut (dyn FnMut(Iid, Timestamp, u64) -> Result<()> + Send),
    ) -> Result<usize>;
}
