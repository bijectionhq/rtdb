//! What a writer finishes after a commit, or on a pass a control plane or a due item drives: a pending erase's ledger
//! entry and receipt, and the keys of the custody groups this database revoked.
//!
//! Every pass recomputes from the folded state, so a pass a crash cut short is finished by the next.

use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet};
use rtdb_store::directory::registers::masking_mark::MaskingMark;
use rtdb_format::log_record::Record;
use rtdb_reclaim::erase::{receipt::armed_deadline, rotation::retirement_deadline};
use rtdb_tx::transact::{Op, Receipt, ScopedTransact, Transact, Window};
use rtdb_types::transaction_api::settlement::Erasure;
use rtdb_types::{Result, Timestamp, kernel::Pos};

use super::{erasure::{ErasureView, ErasureWork}, erasure_pending};

/// What one pass revoked.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct ReclaimedKeys {
    pub custody_groups: Vec<[u8; 16]>,
}

impl ErasureWork<'_> {
    /// One reclaim pass: settles fork caps, releases the forks that no longer need a pin, publishes the catalog, and
    /// destroys the key of every custody group this database created and revoked.
    pub async fn reclaim_keys(&mut self) -> Result<ReclaimedKeys> {
        Box::pin(async move {
            let reclaimed = async {
                self.database.forks().settle_fork_caps().await?;
                let writer_epoch = self.database.authority()?;
                self.database.forks().release_forks(writer_epoch).await?;
                // An idle database flushes nothing, so only this names a published rewrite or moves its pages along.
                self.database.flush_writer().publish_catalog(writer_epoch).await?;
                self.revoke_inherited().await?;
                self.revoke_custody_keys().await
            }.await;
            self.database.erasure().arm_obligations().await;
            reclaimed
        }).await
    }

    /// Destroys, in the key home, the key of each custody group this database created and the fold has revoked; a
    /// group inherited from an ancestor keeps its key, and the fold hides it here alone. Repeatable.
    /// A failure arms a `Revoke` due item, due now, and leaves [`Self::revocation_owed`] set, which the writer tick of
    /// the node that writes the database retries while it stays awake.
    pub(super) async fn revoke_custody_keys(&mut self) -> Result<ReclaimedKeys> {
        let revoked = self.destroy_revoked_custody_keys().await;
        if revoked.is_err() {
            self.database.erasure().arm_revocation().await;
        }
        revoked
    }

    /// Revokes here each custody group an ancestor's revocation records name that the fold still holds live, so that
    /// its files are rewritten without the group's rows, as for a revocation of the database's own.
    /// It reads the ancestors' marks afresh: the `Revoke` due item an ancestor armed for it is spent once it runs.
    async fn revoke_inherited(&mut self) -> Result<()> {
        use sha2::{Digest as _, Sha256};
        self.refresh_ledgers_now().await?;
        for group in self.database.erasure().inherited_revocations_owed() {
            let Some(inventory) = self.database.state().transactions.head().meta.custody_inventory(group) else { continue };
            let digest = Sha256::new().chain_update(b"rtdb.multi/inherited-revocation").chain_update(group).finalize();
            let request = Transact {
                key: digest[..16].to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
                ops: vec![Op::RevokeCustodyGroup { group, inventory_sha256: inventory.sha256 }],
                otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None,
            };
            self.database.apply_transaction(&request).await?;
        }
        Ok(())
    }

    /// Owes the destroy of the key of each group this database created and revoked, records the revocations where its
    /// descendants read them, then executes every destroy its fork family owes.
    async fn destroy_revoked_custody_keys(&mut self) -> Result<ReclaimedKeys> {
        self.database.authority()?;
        let meta = Arc::clone(&self.database.state().transactions.head().meta);
        let vault = self.database.custody.tokens().custody_vault().with_origins(meta.custody_origins());
        let mut owed = Vec::new();
        for (group, revoked) in own_revocations(&meta) {
            if !vault.destroyed(group).await? { owed.push((group, revoked)); }
        }
        self.database.erasure().owe_custody_destroys(&meta, &owed).await?;
        self.database.erasure().record_revocations(&meta).await?;
        let own = self.database.options.database;
        let custody_groups = self.database.options.domain_storage.discharge_custody_destroys(own).await?;
        self.database.erasure().settle_custody(meta.latest_custody_revocation());
        Ok(ReclaimedKeys { custody_groups })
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
                self.database.writes().append_control(writer_epoch, Record::EraseRecorded { at, ledger_at, masked_through }).await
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
    pub(super) async fn arm_revocation(&self) {
        let Some(sink) = self.database.options.obligation_sink.clone() else { return };
        let state = self.database.state();
        let armed = match state.coordinates.position(state.head) {
            Ok(through) => {
                let set = ObligationSet { through, obligations: vec![Obligation { at: (self.database.clock)(), reason: ObligationReason::Revoke }] };
                sink.arm(self.database.options.database, &set).await
            }
            Err(error) => Err(error),
        };
        if let Err(error) = armed {
            tracing::error!(metric = "rtdb_obligation_arm_failed", db_id = %self.database.options.database, code = %error.code,
                "A revoked custody key's retry could not be armed; the next commit or writer start retries it");
        }
    }

    /// Whether the fold holds live a group an ancestor's revocation records name, as the last ledger refresh read them,
    /// or no refresh has read them yet. Reads no record: an ancestor's new one reaches a parked or idle database
    /// through the `Revoke` due item its writer arms here, whose reclaim pass refreshes the ledgers.
    fn inherited_revocation_owed(&self) -> bool {
        self.database.seat.health.prefix().is_some() && (self.database.ledger_reads.revocation_mark().is_none() || !self.inherited_revocations_owed().is_empty())
    }

    /// The custody groups an ancestor's revocation records name, as last read, that the fold still holds live.
    fn inherited_revocations_owed(&self) -> Vec<[u8; 16]> {
        let Some(committed) = self.database.seat.health.prefix() else { return Vec::new() };
        let meta = &committed.transactions.head().meta;
        self.database.ledger_reads.current().revoked_groups().iter().copied()
            .filter(|group| meta.custody_group_live(*group).unwrap_or(false))
            .collect()
    }

    /// Records each custody revocation of this database's own history in its revocation ledger, where its descendants
    /// read it, and advances its masking mark to the newest, then arms a `Revoke` due item on every descendant, whose reclaim pass revokes the group in its own fold
    /// and so rewrites its files: a parked descendant is woken for it. One record per position, create-only.
    /// Nothing is done once a pass has settled every revocation the fold holds, so each revocation arms its
    /// descendants at least once, from the pass that settles it.
    async fn record_revocations(&self, meta: &rtdb_fold_persisted::meta::FoldMeta) -> Result<()> {
        let settled = self.database.custody.settled();
        if meta.latest_custody_revocation() == settled { return Ok(()); }
        let own = meta.head().basis.database_id();
        let mut by_position = std::collections::BTreeMap::<u64, Vec<[u8; 16]>>::new();
        for (group, basis) in meta.custody_revocations().filter(|(_, basis)| basis.database_id() == own) {
            by_position.entry(basis.position()).or_default().push(group);
        }
        if by_position.is_empty() { return Ok(()); }
        let domain = &self.database.options.domain;
        let listed = rtdb_fold_persisted::ledger::erase_ledger::revocations_listed(self.database.store.as_ref(), domain, self.database.options.database).await?;
        let newest = by_position.keys().next_back().copied().max(listed.last().copied());
        by_position.retain(|position, _| !listed.contains(position));
        if !by_position.is_empty() {
            let publication = self.database.flush_read().publications().publication();
            for (position, groups) in by_position {
                rtdb_fold_persisted::ledger::erase_ledger::write_revocation(publication.store.as_ref(), domain, self.database.options.database, position, groups).await?;
            }
            publication.keys.publish().await?;
        }
        if let Some(marks) = self.database.options.domain_storage.masking_marks() {
            marks.advance(self.database.options.database, MaskingMark { erase: None, revocation: newest }).await?;
        }
        let Some(sink) = self.database.options.obligation_sink.clone() else { return Ok(()) };
        let set = ObligationSet { through: 0, obligations: vec![Obligation { at: meta.head().system_time, reason: ObligationReason::Revoke }] };
        for descendant in rtdb_unit_store::crypt::lineage::descendants(self.database.store.as_ref(), self.database.options.database).await? {
            sink.arm(descendant, &set).await?;
        }
        Ok(())
    }

    /// Owes, durably and before the revocation is acknowledged, the destroy of the key of each of `revoked` this
    /// database created that the committed head holds revoked, without asking the key home; records the revocation and
    /// advances the masking mark past it, which the destroy waits for; then arms a collection pass, which executes it
    /// should this database end first.
    /// A retry answered from its receipt owes its own groups, though a later revocation may be the head's latest.
    pub(super) async fn owe_committed_revocations(&self, revoked: &std::collections::BTreeSet<[u8; 16]>) -> Result<()> {
        let meta = Arc::clone(&self.database.state().transactions.head().meta);
        let groups: Vec<_> = own_revocations(&meta).filter(|(group, _)| revoked.contains(group)).collect();
        self.owe_custody_destroys(&meta, &groups).await?;
        self.record_revocations(&meta).await?;
        let Some(sink) = self.database.options.obligation_sink.clone() else { return Ok(()) };
        let set = ObligationSet { through: 0, obligations: vec![Obligation { at: meta.head().system_time, reason: ObligationReason::Collect }] };
        sink.arm(self.database.options.database, &set).await
    }

    async fn owe_custody_destroys(&self, meta: &rtdb_fold_persisted::meta::FoldMeta, groups: &[([u8; 16], rtdb_types::rtdb_v1::Basis)]) -> Result<()> {
        let own = self.database.options.database;
        let deadlines: std::collections::BTreeMap<_, _> = meta.custody_erase_by().collect();
        for (group, revoked) in groups {
            // A group folded before revocations carried their time has no deadline left to wait for.
            let deadline = deadlines.get(group).copied().unwrap_or(Timestamp::MIN);
            self.database.options.domain_storage.owe_custody_destroy(own, own, *group, revoked.position(), deadline).await?;
        }
        Ok(())
    }

    /// Whether the fold has revoked a custody group this database created whose key was not yet found destroyed, or
    /// still holds live a group an ancestor's revocation records name, which a reclaim pass revokes here.
    /// Reads no key home: a destroyed key stays destroyed, so only a revocation folded after the last pass that found
    /// every key destroyed can owe another.
    /// A database with no recovered prefix (not yet opened, or withdrawn) owes nothing it could act on yet.
    pub fn revocation_owed(&self) -> bool {
        let Some(committed) = self.database.seat.health.prefix() else { return false };
        let latest = committed.transactions.head().meta.latest_custody_revocation();
        latest.is_some() && self.database.custody.settled() != latest
            || self.inherited_revocation_owed()
    }

    /// [`Self::revocation_owed`], asked of the key home where the memo has not settled it. A key the key home cannot
    /// answer for is owed.
    pub(super) async fn revocation_owed_checked(&self) -> bool {
        if self.inherited_revocation_owed() { return true; }
        if !self.revocation_owed() { return false; }
        let meta = Arc::clone(&self.database.state().transactions.head().meta);
        let vault = self.database.custody.tokens().custody_vault().with_origins(meta.custody_origins());
        for (group, _) in meta.custody_revocations() {
            if vault.owns(group) && !vault.destroyed(group).await.unwrap_or(false) {
                return true;
            }
        }
        self.settle_custody(meta.latest_custody_revocation());
        false
    }

    pub(super) fn settle_custody(&self, through: Option<rtdb_types::rtdb_v1::Basis>) {
        self.database.custody.settle(through);
    }

    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Pos) -> Result<Timestamp> {
        let deadline = self.database.state().transactions.head().meta.erase_by(erase.0);
        retirement_deadline(deadline).ok_or_else(|| rtdb_types::Anomaly::fault(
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

/// Each custody group the database whose fold `meta` is created and has revoked, with the revocation's basis.
fn own_revocations(meta: &rtdb_fold_persisted::meta::FoldMeta) -> impl Iterator<Item = ([u8; 16], rtdb_types::rtdb_v1::Basis)> + '_ {
    let own = meta.head().basis.database_id();
    meta.custody_revocations().filter(move |(group, _)| meta.custody_origin(*group) == Some(own))
}
