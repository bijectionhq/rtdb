//! What a writer finishes after a commit, or on a pass a control plane or a due item drives: a pending erase's ledger
//! entry and receipt, and the keys of the custody groups this database revoked.
//!
//! Every pass recomputes from the folded state, so a pass a crash cut short is finished by the next.

use rtdb_format::db_log::Record;
use rtdb_index::fold_meta::EraseBy;
use rtdb_tx::transact::{Erasure, Receipt, ScopedTransact};
use rtdb_types::{Result, Timestamp, kernel::Pos};

use super::{MultiDatabase, erasure_pending};

/// What one pass revoked.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReclaimedKeys {
    pub custody_groups: Vec<[u8; 16]>,
}

impl MultiDatabase {
    /// One reclaim pass: settles fork caps, releases the forks that no longer need a pin, publishes the catalog, and
    /// destroys the key of every custody group this database created and revoked.
    pub async fn reclaim_keys(&mut self) -> Result<ReclaimedKeys> {
        Box::pin(async move {
            let reclaimed = async {
                self.settle_fork_caps().await?;
                let tenure = self.authority()?;
                self.release_forks(tenure).await?;
                // An idle database flushes nothing, so only this names a published rewrite or moves its pages along.
                self.publish_catalog(tenure).await?;
                self.revoke_custody_keys().await
            }.await;
            self.arm_obligations().await;
            reclaimed
        }).await
    }

    /// Destroys, in the key home, the key of each custody group this database created and the fold has revoked; a
    /// group inherited from an ancestor keeps its key, and the fold hides it here alone. Repeatable.
    /// A failure arms a `Revoke` due item, due now, whose sweep reaches this database's writer again, so the tombstone
    /// is retried without waiting for the next commit or writer start.
    pub(super) async fn revoke_custody_keys(&mut self) -> Result<ReclaimedKeys> {
        let revoked = self.destroy_revoked_custody_keys().await;
        if revoked.is_err() {
            self.arm_revocation().await;
        }
        revoked
    }

    pub(super) async fn arm_revocation(&self) {
        let Some(sink) = self.options.obligation_sink.clone() else { return };
        let state = self.state();
        let armed = match state.coordinates.position(state.head) {
            Ok(through) => {
                let set = super::ObligationSet { through, obligations: vec![super::Obligation { at: (self.clock)(), reason: super::ObligationReason::Revoke }] };
                sink.arm(self.options.database, &set).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = armed {
            tracing::error!(metric = "rtdb_obligation_arm_failed", db_id = %self.options.database, code = %error.code,
                "A revoked custody key's retry could not be armed; the next commit or writer start retries it");
        }
    }

    async fn destroy_revoked_custody_keys(&mut self) -> Result<ReclaimedKeys> {
        self.authority()?;
        let meta = std::sync::Arc::clone(&self.state().transactions.head().meta);
        let vault = self.tokens.custody_vault().with_origins(meta.custody_origins());
        let mut reclaimed = ReclaimedKeys::default();
        for (group, _) in meta.custody_revocations() {
            if !vault.owns(group) || vault.check_readable(group).await.is_err() {
                continue;
            }
            vault.revoke(group).await?;
            self.options.units.forget_custody(*self.options.database.as_bytes(), group);
            reclaimed.custody_groups.push(group);
        }
        Ok(reclaimed)
    }

    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Pos) -> Result<Timestamp> {
        match self.state().transactions.head().meta.erase_by(erase.0) {
            EraseBy::Passed => Ok(Timestamp::MIN),
            EraseBy::Due(deadline) => Ok(deadline),
            EraseBy::Unknown => Err(rtdb_types::Anomaly::fault(
                "rtdb.multi/erasure-deadline-unknown", format!("The erase at {} has no legal deadline", erase.0))),
        }
    }

    /// Writes the pending erase's ledger entry, then arms its receipt with an `EraseRecorded`; repeatable.
    pub(super) async fn finish_pending_erasure(&mut self) -> Result<()> {
        Box::pin(async move {
            let Some(basis) = self.state().transactions.pending_erasure() else { return Ok(()) };
            let recorded = async {
                let tenure = self.authority()?;
                self.ensure_pending_ledger_entry().await?;
                self.append_control(tenure, Record::EraseRecorded { at: basis.position() }).await
            }.await;
            self.arm_obligations().await;
            recorded
        }).await
    }

    pub(super) async fn complete_erase_receipt(&mut self, mut receipt: Receipt, scope: Option<ScopedTransact<'_>>) -> Result<Receipt> {
        if receipt.erasure == Some(Erasure::Pending) {
            self.finish_pending_erasure().await?;
            let stored = self.current_tx_status(&receipt.key, scope).await?;
            if !matches!(stored.erasure, Some(Erasure::Armed { .. })) {
                return Err(erasure_pending());
            }
            receipt.erasure = stored.erasure;
        }
        Ok(receipt)
    }

    /// Restarts this writer's reads over the files' successors: an erase pass punctured a file its view still names,
    /// which a reader whose view follows its successors from now on reads through the replacement.
    pub(super) async fn follow_successors(&mut self) -> Result<()> {
        let head = self.catalogs.following(self.state().transactions.head().clone());
        let resident: Vec<_> = head.catalog.tables().filter(|table| head.catalog.is_resident(table)).cloned().collect();
        let followed = head.make_resident(&resident).await?;
        self.committed.as_mut().ok_or_else(super::no_writer)?.transactions.rebase(followed)?;
        let pipeline = self.new_pipeline()?;
        self.writer.as_mut().ok_or_else(super::no_writer)?.pipeline = pipeline;
        Ok(())
    }

    /// Refuses a write while an erase's receipt waits for its ledger entry.
    pub(super) fn require_armed_erasure(&self) -> Result<()> {
        if self.state().transactions.pending_erasure().is_some() {
            return Err(erasure_pending());
        }
        Ok(())
    }
}
