//! Base effects lent to the current ordering state for one serialized operation.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use rtdb_budget::memory::MemoryBudget;
use rtdb_fold_core::erasure::EraseInflight;
use rtdb_fold_persisted::{head::HeadState, history::DbHead, ledger::erase_ledger::{AncestorMarks, ErasureReader, MaskingMarks}, meta::HeadLimits, persisted::history::ForkFrom};
use logkeeper_contract::Lsn;
use rtdb_log::{DatabaseLog, restorable_floor::{RestorableFloor, RetainedHistory}};
use rtdb_tx::{floor::{FloorClamp, FloorRaise}, request::RequestKind, transact::{GuardedWrite, Receipt}};
use rtdb_unit_store::{cache::BufferPool, unit_store::UnitStore};
use rtdb_value::{coord::Version, error::Result, timestamp::Timestamp};
use tokio::sync::{Notify, mpsc};
use uuid::Uuid;

use crate::{AppendAuthority, ComposedChild, Restored, ShardedPoint, due::DueReporter, erasure::ErasureView, flush::FlushRead, publication::StagingGround, runtime::{LifecycleStream, WriteStream}, writer::{Origin, SealJob}};
use super::{WriterCore, plane::PlaneState};

pub(super) enum InstalledOrder {
    Aligned,
    Sized(Box<dyn PlaneState>),
    Ordering,
}

/// Restores the installed ordering authority even if a pending operation is cancelled.
struct Ordered<'a> {
    stream: &'a mut WriterCore,
    order: Option<Box<dyn PlaneState>>,
}

impl Drop for Ordered<'_> {
    fn drop(&mut self) {
        if let Some(order) = self.order.take() {
            self.stream.plane_state = InstalledOrder::Sized(order);
        }
    }
}

impl WriterCore {
    pub fn resume_order(&mut self) -> Option<Arc<Notify>> {
        let InstalledOrder::Sized(order) = &mut self.plane_state else { return None };
        Some(order.resume())
    }

    fn order(&mut self) -> Option<Ordered<'_>> {
        if !matches!(self.plane_state, InstalledOrder::Sized(_)) {
            return None;
        }
        let InstalledOrder::Sized(order) = std::mem::replace(&mut self.plane_state, InstalledOrder::Ordering) else { unreachable!() };
        Some(Ordered { stream: self, order: Some(order) })
    }

    pub async fn order_flush(&mut self) -> Result<Option<Lsn>> {
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").flush(&mut *transfer.stream).await
    }

    pub async fn order_enforce_flush(&mut self) -> Result<()> {
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").enforce_flush(&mut *transfer.stream).await
    }

    pub async fn order_park(&mut self) -> Result<()> {
        let epoch = self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").prepare_park(&mut *transfer.stream).await?;
        drop(transfer.order.take());
        transfer.stream.plane_state = InstalledOrder::Aligned;
        transfer.stream.refresh().await?;
        transfer.stream.writes().install_writer(epoch)
    }

    pub async fn order_raise_floor(&mut self, requested: Version) -> Result<FloorRaise> {
        self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").raise_floor(&mut *transfer.stream, requested).await
    }

    pub async fn order_restore(&mut self, time: Timestamp, keep_undone: Option<String>) -> Result<Restored> {
        self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").restore(&mut *transfer.stream, time, keep_undone).await
    }

    pub async fn order_fork_point(&mut self, from: ForkFrom) -> Result<ShardedPoint> {
        self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").fork_point(&mut *transfer.stream, from).await
    }

    pub async fn order_fork_pin(&mut self, pinned: rtdb_history::lineage::ForkPinned) -> Result<()> {
        self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").pin_fork(&*transfer.stream, pinned).await
    }

    pub async fn order_fork(&mut self, child: Uuid, from: ForkFrom) -> Result<ComposedChild> {
        self.retention_authority()?;
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").compose_fork(&mut *transfer.stream, child, from).await
    }

    /// The physical retention operations of the seat also serve Home after the appender handoff.
    pub(super) fn retention_authority(&self) -> Result<AppendAuthority> {
        self.require_locally_clear()?;
        let epoch = self.seated_authority().ok_or_else(rtdb_log::no_writer)?;
        let seat = self.segment_log().seat().ok_or_else(rtdb_log::no_writer)?;
        if seat.stand().fence_seen() { return Err(rtdb_log::no_writer()); }
        Ok(epoch)
    }

    pub async fn order_submit(&mut self, seals: &mpsc::UnboundedSender<SealJob>, request: GuardedWrite, origin: Origin) {
        let Some(mut transfer) = self.order() else { return origin.refuse(rtdb_log::no_writer()); };
        transfer.order.as_mut().expect("the ordering state was taken").submit(&mut *transfer.stream, seals, request, origin).await;
    }

    pub async fn order_exact(&mut self, receipt: Receipt) -> Result<(Receipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        if let Some(mut transfer) = self.order() {
            return transfer.order.as_mut().expect("the ordering state was taken").exact(&mut *transfer.stream, receipt).await;
        }
        self.applied_through(receipt.basis.position()).await?;
        let frame = self.write_view().adapter_exact_seal(&receipt).await?;
        Ok((receipt, frame))
    }

    pub async fn order_erase(&mut self, receipt: Receipt) -> Result<Receipt> {
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").settle_erase(&mut *transfer.stream, receipt).await
    }

    pub async fn order_masks(&mut self, through: Version) -> Result<()> {
        let mut transfer = self.order().ok_or_else(rtdb_log::no_writer)?;
        transfer.order.as_mut().expect("the ordering state was taken").publish_masks(&mut *transfer.stream, through).await
    }
}


#[async_trait]
impl crate::runtime::ExactStream for WriterCore {
    async fn apply_through(&mut self, position: u64) -> Result<()> { self.applied_through(position).await }

    async fn aligned_exact(&self, receipt: &Receipt) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        self.write_view().adapter_exact_seal(receipt).await
    }
}

#[async_trait]
impl WriteStream for WriterCore {
    fn database(&self) -> Uuid { self.options().database }
    fn durable_head(&self) -> &HeadState { self.state().transactions.head() }
    fn memory(&self) -> &Arc<MemoryBudget> { &self.options().memory }
    fn buffers(&self) -> Arc<BufferPool> { self.buffers() }
    fn receipt_retention(&self) -> Duration { self.options().adapter_receipt_retention }
    fn has_deadline_index(&self) -> bool { self.options().row_deadline_store.is_some() }

    async fn require_grant(&self, home_epoch: u64, epoch: u64, expiry: Timestamp, kind: RequestKind) -> Result<()> {
        self.require_ordered_grant(home_epoch, epoch, expiry, kind).await
    }

    async fn authorize_fences(&self, request: GuardedWrite, head: &DbHead) -> Result<GuardedWrite> {
        self.authorize_fence_writes(request, head).await
    }

    async fn finish_owed_erase(&mut self, position: u64) -> Result<()> {
        self.applied_through(position).await?;
        self.erasure_work().finish_owed_erasure().await?;
        self.erasure().report_due().await;
        Ok(())
    }

    fn erasure(&self) -> ErasureView<'_> { self.erasure() }
    fn erasure_reader(&self) -> &Arc<ErasureReader> { self.erasure_reader() }
    fn flush_read(&self) -> FlushRead<'_> { self.flush_read() }
    fn unit_store(&self) -> &Arc<UnitStore> { self.unit_store() }
    fn family_lineage(&self) -> Uuid { self.family_lineage() }
    fn masking_marks(&self) -> Option<&MaskingMarks> { self.options().masking_marks.as_ref() }
    fn erase_inflight(&self) -> EraseInflight { self.options().erase_inflight }
    fn due_reporter(&self) -> Option<&dyn DueReporter> { self.options().due_reporter.as_deref() }
    fn staging_ground(&self) -> Result<StagingGround> { self.staging_ground() }
}


#[async_trait]
impl LifecycleStream for WriterCore {
    fn fold_limits(&self) -> HeadLimits { self.catalogs().fold_meta_limits }
    fn domain(&self) -> &str { &self.options().domain }

    async fn refresh_order_masks(&mut self) -> Result<()> {
        self.erasure_work().refresh_stream_masks(AncestorMarks::Fresh).await
    }

    fn publish_masked_read(&self) { self.publish_exact_mirror(); }

    async fn finish_owed_for_flush(&mut self) -> Result<()> { self.erasure_work().finish_owed_erasure().await }

    fn masked_unrooted(&mut self, mark: &rtdb_fold_core::erasure::LedgerMark) { self.erasure_work().masked_under(mark); }

    async fn cover_unrooted(&mut self) -> Result<()> { self.erasure_work().cover_unrooted().await }

    async fn chain_of(&self, ancestors: Vec<Uuid>) -> Result<Vec<Uuid>> { self.chain_of(ancestors).await }

    async fn publish_home_checkpoint(&mut self, home_epoch: u64) -> Result<()> {
        use rtdb_fold_persisted::durable_roots::retained::RegisteredRetainedRoot;
        use rtdb_unit_store::reclaim_ledger::CollectionRecords;

        let epoch = self.retention_authority()?;
        self.refresh().await?;
        if self.retention_authority()?.epoch != epoch.epoch {
            return Err(rtdb_log::no_writer());
        }
        let Some((_, newest)) = self.state().root_publishes.clone() else { return Ok(()) };
        let through = Lsn(newest.root_publish.through.0);
        let digest = newest.root_publish.root;
        let store = Arc::clone(self.unit_store());
        let database = self.options().database;
        let registered = RegisteredRetainedRoot::require(store.as_ref(), database, through, digest).await?;
        match registered.image(store.as_ref()).await {
            Ok(_) => {}
            Err(error) if error.is(&rtdb_value::error::Kind::NotFound(rtdb_value::error::NotFoundKind::MissingObject)) => {
                let depth = self.state().transactions.head().meta.fork_depth();
                self.flush_read().put_root_object_at(epoch, newest.root_publish, depth, newest.at).await?;
                registered.image(store.as_ref()).await?;
            }
            Err(error) => return Err(error),
        }
        CollectionRecords::new(store.as_ref()).write_root_register(database, home_epoch, [(through.0, digest)], None).await
    }

    async fn drop_checkpointed_segments(&mut self) -> Result<()> {
        let epoch = self.retention_authority()?;
        self.flush_writer().drop_seated_segments(epoch).await
    }

    async fn floor_clamp(&self, head: &HeadState, home_pin: Option<Timestamp>) -> Result<Option<FloorClamp>> {
        let pin = [self.read_pins.floor_time(), home_pin].into_iter().flatten().min();
        self.floor_clamp_with_pin(head, pin).await
    }

    async fn raise_home_floor(&mut self, floor: RestorableFloor) -> Result<bool> {
        self.applied_through(floor.position).await?;
        let epoch = self.retention_authority()?;
        self.flush_read().raise_restorable_floor_to(epoch, floor).await
    }

    async fn retained_history(&self) -> Result<RetainedHistory> {
        let log = self.seated_log().ok_or_else(rtdb_log::no_writer)?;
        let observed = log.observe_head().await.map_err(rtdb_log::log_error)?;
        RetainedHistory::from_head(&observed.head).map_err(rtdb_log::log_error)
    }

    fn seated_log(&self) -> Option<&DatabaseLog> { self.segment_log().seat().map(|seat| &seat.log) }
    fn object_names(&self) -> &rtdb_keys::lineage::ObjectNameKey { self.catalogs().lineage_keys.object_names() }

    async fn commit_time(&self) -> Result<Timestamp> { self.commit_time().await }

    async fn publish_restore_marker(&mut self, at: Lsn) -> Result<()> { self.forks().publish_restore_marker(at).await }
}
