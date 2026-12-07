//! What a writer finishes after a commit, or on a pass a control plane or a due item drives: a pending erase's ledger
//! entry and receipt, fork cap settlement, fork release, catalog publication, and lineage mask application.
//!
//! Every pass recomputes from the folded state, so a pass a crash cut short is finished by the next.

use rtdb_fold_persisted::meta::FoldMetaView;

use rtdb_format::log_record::Record;
use rtdb_reclaim::erase::{receipt::armed_deadline, rotation::retirement_deadline};
use rtdb_tx::transact::{Receipt, ScopedTransact};
use rtdb_reclaim::erase::settlement::Erasure;
use rtdb_value::{error::Result, timestamp::Timestamp, coord::Version};

use super::{erasure::{ErasureView, ErasureWork}, erasure_pending};

impl ErasureWork<'_> {
    /// One reclaim pass: settles fork caps, releases the forks that no longer need a pin, publishes the catalog, and
    /// applies pending lineage masks.
    pub async fn reclaim_keys(&mut self) -> Result<()> {
        Box::pin(async move {
            let reclaimed = async {
                self.database.forks().settle_fork_caps().await?;
                let writer_epoch = self.database.authority()?;
                self.database.forks().release_forks(writer_epoch).await?;
                // An idle database flushes nothing, so only this names a published rewrite or moves its pages along.
                self.database.flush_writer().publish_catalog(writer_epoch).await?;
                self.database.apply_lineage_masks().await?;
                Ok(())
            }.await;
            self.database.erasure().arm_obligations().await;
            reclaimed
        }).await
    }

    /// Writes the pending erase's ledger entry, then arms its receipt with an `EraseRecorded`; repeatable.
    pub(super) async fn finish_pending_erasure(&mut self) -> Result<()> {
        Box::pin(async move {
            let Some(basis) = self.database.state().transactions.pending_erasure() else { return Ok(()) };
            let recorded = async {
                let writer_epoch = self.database.authority()?;
                let at = basis.position();
                let (ledger_at, masked_through) = self.database.erasure().ensure_pending_ledger_entry(at).await?;
                self.refresh_ledgers_now().await?;
                self.database.writes().append_control(writer_epoch, Record::EraseRecorded { at: rtdb_value::coord::Version(at), ledger_at, masked_through }).await
            }.await;
            self.database.erasure().arm_obligations().await;
            recorded
        }).await
    }

    pub(super) async fn complete_erase_receipt(&mut self, mut receipt: Receipt, scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        if receipt.erasure == Some(Erasure::Pending) {
            self.finish_pending_erasure().await?;
            let stored = self.database.write_view().current_tx_status(&receipt.key, scope).await?;
            let unreadable_by = armed_deadline(stored.erasure).ok_or_else(erasure_pending)?;
            receipt.erasure = Some(Erasure::Armed { unreadable_by });
        }
        Ok(receipt)
    }

    /// Restarts this writer's reads over the files' successors: an erase pass punctured a file its view still names,
    /// which a reader whose view follows its successors from now on reads through the replacement.
    pub(super) async fn follow_successors(&mut self) -> Result<()> {
        let head = self.database.catalogs.following(self.database.state().transactions.head().clone());
        let resident: Vec<_> = head.catalog.tables().filter(|table| head.catalog.is_resident(table)).cloned().collect();
        let followed = head.make_resident(&resident).await?;
        self.database.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?.transactions.rebase(followed)?;
        let pipeline = self.database.write_view().new_pipeline()?;
        self.database.write_state.writer.as_mut().ok_or_else(rtdb_log::no_writer)?.pipeline = pipeline;
        Ok(())
    }
}

impl ErasureView<'_> {
    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Version) -> Result<Timestamp> {
        let deadline = self.database.state().transactions.head().meta.erase_by(erase.0);
        retirement_deadline(deadline).ok_or_else(|| rtdb_value::error::Anomaly::fault(
            "rtdb.multi/erasure-deadline-unknown", format!("The erase at {} has no legal deadline", erase.0),
        ))
    }

    /// Refuses a write while an erase's receipt waits for its ledger entry.
    pub(super) fn require_armed_erasure(&self) -> Result<()> {
        if self.database.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        Ok(())
    }
}
