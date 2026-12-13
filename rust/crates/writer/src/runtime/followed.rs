//! A follower's checked Home prefix and the services that open its retained streams.

use std::sync::Arc;

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_effects::Monotonic;
use rtdb_fold_persisted::{head::HeadState, ledger::erase_ledger::ErasureReader};
use rtdb_format::log_record::{ContinuingRecord, shard::ShardId};
use rtdb_log::segment_log::SegmentLog;
use rtdb_tx::follower::Follower;
use rtdb_value::{coord::{Version, WriterEpoch}, error::{Anomaly, Result}};
use uuid::Uuid;

use crate::{cut_evidence::ArchiveSource, record_protection::LogRecordProtection};




/// Read-only services for the same database as the replica's prefix.
pub struct FollowedServices {
    pub archive: ArchiveSource,
    pub protection: Arc<LogRecordProtection>,
    pub monotonic: Arc<dyn Monotonic>,
    pub buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub unpublished_bytes: u64,
    pub erasure_reader: Arc<ErasureReader>,
    pub erase_ledger_bytes: u64,
}

impl FollowedServices {
    pub fn masked(&self, head: &HeadState) -> HeadState {
        crate::erasure::mask_applied_head(head, &self.erasure_reader, self.erase_ledger_bytes)
    }
}
