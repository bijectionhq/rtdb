//! Operations performed at the seated stream's ordering point.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{head::HeadState, history::DbHead, ledger::erase_ledger::{ErasureReader, MaskingMarks}};
use rtdb_tx::{request::RequestKind, transact::{GuardedWrite, Receipt}};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use crate::{due::DueReporter, erasure::ErasureView, flush::FlushRead, publication::StagingGround, writer::{Origin, SealJob}};

/// The base seal operations used by an ordered runtime.
#[async_trait]
pub trait ExactStream: Send + Sync {
    async fn apply_through(&mut self, position: u64) -> Result<()>;
    async fn aligned_exact(&self, receipt: &Receipt) -> Result<Option<SealedFrame>>;
}

/// The base stream effects used to admit, settle and seal a queued write.
#[async_trait]
pub trait WriteStream: ExactStream {
    fn database(&self) -> Uuid;
    fn durable_head(&self) -> &HeadState;
    fn memory(&self) -> &Arc<MemoryBudget>;
    fn buffers(&self) -> Arc<BufferPool>;
    fn receipt_retention(&self) -> Duration;
    fn has_deadline_index(&self) -> bool;

    async fn require_grant(&self, home_epoch: u64, epoch: u64, expiry: Timestamp, kind: RequestKind) -> Result<()>;
    async fn authorize_fences(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite>;
    async fn finish_owed_erase(&mut self, position: u64) -> Result<()>;

    fn erasure(&self) -> ErasureView<'_>;
    fn erasure_reader(&self) -> &Arc<ErasureReader>;
    fn flush_read(&self) -> FlushRead<'_>;
    fn unit_store(&self) -> &Arc<UnitStore>;
    fn family_lineage(&self) -> Uuid;
    fn masking_marks(&self) -> Option<&MaskingMarks>;
    fn erase_inflight(&self) -> EraseInflight;
    fn due_reporter(&self) -> Option<&dyn DueReporter>;
    fn staging_ground(&self) -> Result<StagingGround>;
}

/// The state installed for the duration of a seated runtime's append authority.
/// Its operations run between requests of the same stream owner.
#[async_trait]
pub trait SeatedOrder: Send + Sync {
    fn resume(&mut self) -> Arc<Notify>;
    async fn submit(&mut self, stream: &mut dyn WriteStream, seals: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin);
    async fn settle_erase(&mut self, stream: &mut dyn WriteStream, receipt: Receipt) -> Result<Receipt>;
    async fn publish_masks(&mut self, stream: &mut dyn WriteStream, through: Version) -> Result<()>;
    async fn exact(&mut self, stream: &mut dyn ExactStream, receipt: Receipt) -> Result<(Receipt, Option<SealedFrame>)>;
}
