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

use crate::{OwnerPoolResolver, cut_evidence::ArchiveSource, record_protection::LogRecordProtection};

/// One applied prefix, captured on the replica's ordering task.
pub struct FollowedPrefix {
    pub log: SegmentLog,
    pub end: Lsn,
    pub through: Version,
    pub epoch: WriterEpoch,
    pub home: HeadState,
    pub home_positions: Vec<(Option<Version>, ContinuingRecord)>,
}

impl FollowedPrefix {
    pub fn capture(follower: &Follower) -> Result<Self> {
        if let Some(error) = follower.regressed() {
            return Err(error.clone());
        }
        let state = follower.committed().ok_or_else(|| Anomaly::from_code(
            crate::errors::CUT_NOT_APPLIED, "The replica has no applied prefix",
        ))?;
        let home_positions = state.records.iter().enumerate().map(|(index, record)| {
            (state.home.version(Lsn(state.floor.0 + index as u64)), record.clone())
        }).collect();
        Ok(Self {
            log: follower.db_log().clone(),
            end: state.head,
            through: state.stream.version(state.head)?,
            epoch: state.epoch,
            home: state.transactions.head().clone(),
            home_positions,
        })
    }
}

pub struct FollowedStream {
    pub prefix: FollowedPrefix,
    pub services: Arc<FollowedServices>,
}

/// Read-only services for the same database as the replica's prefix.
pub struct FollowedServices {
    pub archive: ArchiveSource,
    pub protection: Arc<LogRecordProtection>,
    pub owner_pools: Option<Arc<dyn OwnerPoolResolver>>,
    pub monotonic: Arc<dyn Monotonic>,
    pub buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub unpublished_bytes: u64,
    pub erasure_reader: Arc<ErasureReader>,
    pub erase_ledger_bytes: u64,
}

impl FollowedServices {
    pub fn masked(&self, head: &HeadState) -> HeadState {
        let head = head.with_lineage_erasures(self.erasure_reader.current());
        match self.erasure_reader.read_mark() {
            Some(mark) => head.with_erasure_reader(Arc::clone(&self.erasure_reader), mark, self.erase_ledger_bytes),
            None => head,
        }
    }
}

/// Original Exact frames for a cut, opened from authenticated owner streams or their archives.
#[async_trait]
pub trait CertificateFrames: Send + Sync {
    async fn certificate_frame(
        &self, database: Uuid, shard: ShardId, from: Version, through: Version, judge: Option<[u8; 32]>,
    ) -> Result<Option<rtdb_history::certificate::SealedFrame>>;
}

pub struct FollowedOwners {
    pub heads: Vec<(ShardId, HeadState, Version)>,
    pub epoch: WriterEpoch,
    pub certificates: Arc<dyn CertificateFrames>,
}
