//! Passive source of original Exact frames for cut certificates.

use rtdb_format::log_record::shard::ShardId;
use rtdb_value::{coord::Version, error::Result};

/// A passive reader of the original Exact frame evidence, on any seat or from its archive.
#[async_trait::async_trait]
pub trait CertificateFrames: Send + Sync {
    async fn certificate_frame(
        &self, database: uuid::Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>>;
}

/// Opens the keeper register and index storage of an addressed reaction custodian.
#[async_trait::async_trait]
pub(crate) trait ReactionDeadlineSource: Send + Sync {
    fn index_storage(&self) -> Option<&crate::DeadlineSink>;

    async fn deadline_log(&self, database: uuid::Uuid) -> Result<Option<rtdb_log::DatabaseLog>>;
}
