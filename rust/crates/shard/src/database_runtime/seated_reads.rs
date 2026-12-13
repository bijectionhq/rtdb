//! Live reads through the Home that owns the seat.

use std::sync::Arc;

use rtdb_history::{certificate::{ReadKind, Selection}, evidence::PlacedEvidence};
use rtdb_value::{cell::CellRange, coord::Version, error::Result};
use rtdb_format::log_record::shard::ShardId;
use rtdb_tx::transact::Receipt;
use rtdb_writer::runtime::{AnchoredReceipt, HomeReceipt, OwnerFeed, OwnerFeedLease, SeatedRead};
use uuid::Uuid;

use crate::{HeadPlacement as _, Home, ShardDatabases, ShardPort, ShardReader, multi::reads::certificate::{LogCertificateFrames, build}};

pub(crate) struct SeatedHomeRead {
    pub(crate) database: Uuid,
    pub(crate) home: Arc<Home>,
    pub(crate) reader: ShardReader,
    pub(crate) logs: Arc<dyn ShardDatabases>,
    pub(crate) routes: Arc<crate::multi::actor::lane::Routes>,
    pub(crate) memory: Arc<rtdb_budget::memory::MemoryBudget>,
    pub(crate) buffers: Arc<rtdb_unit_store::cache::BufferPool>,
    pub(crate) receipt_retention: std::time::Duration,
    pub(crate) erasure_reader: Arc<rtdb_fold_persisted::ledger::erase_ledger::ErasureReader>,
    pub(crate) erase_ledger_bytes: u64,
}

#[async_trait::async_trait]
impl OwnerFeed for SeatedHomeRead {
    async fn register(&self) -> Result<Box<dyn OwnerFeedLease>> {
        crate::HomeRegistration::open(self.home.clone()).await.map(|hold| Box::new(hold) as Box<dyn OwnerFeedLease>)
    }

    async fn request_mark(&self, through: Version, principal: Option<[u8; 32]>) -> Result<Version> {
        self.home.mark(through, principal).await
    }
}

#[async_trait::async_trait]
impl SeatedRead for SeatedHomeRead {
    fn applied_head(&self) -> Result<rtdb_fold_persisted::head::HeadState> {
        let head = self.reader.head().ok_or_else(|| rtdb_value::error::Anomaly::from_code(
            rtdb_writer::errors::INCOMPLETE, "The seated Home has no applied head",
        ))?;
        Ok(rtdb_writer::erasure::mask_applied_head(&head, &self.erasure_reader, self.erase_ledger_bytes))
    }

    async fn fork_certificate(&self, cut: Version) -> Result<Option<PlacedEvidence>> {
        let before = self.home.placement();
        let from = before.mark_fold_state().placed_from();
        if from == 0 || cut.0 < from {
            return Ok(None);
        }
        if before.mark_w().unwrap_or(0) < cut.0 {
            self.home.mark(cut, None).await?;
        }
        let after = self.home.placement();
        let head = self.reader.head();
        let placement = head.as_ref().map(|head| head.meta.shard_placement())
            .filter(|placement| placement.mark_w() > after.mark_w()).unwrap_or(&after);
        let incarnation = after.mark_fold_state().incarnation().marker_position();
        let selection = Selection { tables: Vec::new(), windows: vec![CellRange::ALL] };
        let logs = LogCertificateFrames(Arc::clone(&self.logs));
        let certificate = build(&logs, self.database, placement, head.as_ref(), cut, &selection, &ReadKind::Coverage, incarnation).await?;
        certificate.evidence().map(Some).map_err(rtdb_history::certificate::Invalid::anomaly)
    }

    async fn anchored_receipt(&self, query: AnchoredReceipt<'_>, home: HomeReceipt<'_>) -> Result<Option<Receipt>> {
        let cell = query.anchor.anchor_cell();
        let placement = self.home.placement();
        let owner = placement.owner(cell);
        let result = if owner.shard == ShardId::HOME {
            home.await
        } else {
            let reader = self.routes.local_peer(owner.shard);
            match crate::write::receipt::owner_receipt(owner.shard, reader.as_ref(), query,
                &self.buffers, &self.memory, self.receipt_retention).await
            {
                Err(error) if error.code == rtdb_tx::errors::UNKNOWN_TRANSACTION => Ok(None),
                result => result.map(Some),
            }
        };
        let current = self.home.placement();
        if current.owner(cell) != owner || current.version() != placement.version() {
            return Err(crate::stale("The receipt's anchor moved while its owner answered"));
        }
        result
    }
}
