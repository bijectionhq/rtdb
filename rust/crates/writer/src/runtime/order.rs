//! Operations performed at the seated stream's ordering point.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use logkeeper_contract::Lsn;
use rtdb_log::{DatabaseLog, restorable_floor::{RestorableFloor, RetainedHistory}, sealed_frame::SealedFrame};
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{head::HeadState, history::DbHead, ledger::erase_ledger::{ErasureReader, MaskingMarks}, meta::HeadLimits, persisted::history::ForkFrom};
use rtdb_tx::{floor::{FloorClamp, FloorRaise}, request::RequestKind, transact::{GuardedWrite, Receipt}};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use crate::{ComposedChild, Restored, ShardedPoint, due::DueReporter, erasure::ErasureView, flush::FlushRead, publication::StagingGround, writer::{Origin, SealJob}};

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

/// The base effects of publishing and retaining an ordered stream's root.
#[async_trait]
pub trait LifecycleStream: WriteStream {
    fn fold_limits(&self) -> HeadLimits;
    fn domain(&self) -> &str;
    async fn refresh_order_masks(&mut self) -> Result<()>;
    fn publish_masked_read(&self);
    async fn finish_owed_for_flush(&mut self) -> Result<()>;
    fn masked_unrooted(&mut self, mark: &rtdb_fold_core::erasure::LedgerMark);
    async fn cover_unrooted(&mut self) -> Result<()>;
    async fn chain_of(&self, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>>;
    async fn publish_home_checkpoint(&mut self, home_epoch: u64) -> Result<()>;
    async fn drop_checkpointed_segments(&mut self) -> Result<()>;
    async fn floor_clamp(&self, head: &HeadState, home_pin: Option<Timestamp>) -> Result<Option<FloorClamp>>;
    async fn raise_home_floor(&mut self, floor: RestorableFloor) -> Result<bool>;
    async fn retained_history(&self) -> Result<RetainedHistory>;

    fn seated_log(&self) -> Option<&DatabaseLog>;
    fn object_names(&self) -> &rtdb_keys::lineage::ObjectNameKey;
    async fn commit_time(&self) -> Result<Timestamp>;
    async fn publish_restore_marker(&mut self, at: Lsn) -> Result<()>;
}

/// The state installed for the duration of a seated runtime's append authority.
/// Its operations run between requests of the same stream owner.
#[async_trait]
pub trait SeatedOrder: Send + Sync {
    fn resume(&mut self) -> Arc<Notify>;
    async fn flush(&mut self, stream: &mut dyn LifecycleStream) -> Result<Option<Lsn>>;
    async fn enforce_flush(&mut self, stream: &mut dyn LifecycleStream) -> Result<()>;
    async fn prepare_park(&mut self, stream: &mut dyn LifecycleStream) -> Result<()>;
    async fn raise_floor(&mut self, stream: &mut dyn LifecycleStream, requested: Version) -> Result<FloorRaise>;
    async fn restore(&mut self, stream: &mut dyn LifecycleStream, time: Timestamp, keep_undone: Option<String>) -> Result<Restored>;
    /// Resolves the fork cut over the owners and checkpoints the resulting Home root.
    async fn fork_point(&mut self, stream: &mut dyn LifecycleStream, from: ForkFrom) -> Result<ShardedPoint>;
    /// Records lineage and owner custody before Home appends a fork pin.
    async fn pin_fork(&mut self, stream: &dyn LifecycleStream, pinned: rtdb_history::lineage::ForkPinned) -> Result<()>;
    async fn compose_fork(&mut self, stream: &mut dyn LifecycleStream, child: Uuid, from: ForkFrom) -> Result<ComposedChild>;
    async fn submit(&mut self, stream: &mut dyn WriteStream, seals: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin);
    async fn settle_erase(&mut self, stream: &mut dyn WriteStream, receipt: Receipt) -> Result<Receipt>;
    async fn publish_masks(&mut self, stream: &mut dyn WriteStream, through: Version) -> Result<()>;
    async fn exact(&mut self, stream: &mut dyn ExactStream, receipt: Receipt) -> Result<(Receipt, Option<SealedFrame>)>;
}
