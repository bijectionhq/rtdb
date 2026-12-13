//! Passive source of original Exact frames for cut certificates.

use rtdb_value::error::Result;

/// Opens the keeper register and index storage of an addressed reaction custodian.
#[async_trait::async_trait]
pub(crate) trait ReactionDeadlineSource: Send + Sync {
    fn index_storage(&self) -> Option<&crate::DeadlineSink>;

    async fn deadline_log(&self, database: uuid::Uuid) -> Result<Option<rtdb_log::DatabaseLog>>;
}
