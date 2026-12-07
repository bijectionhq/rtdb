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
use rtdb_reclaim::erase::settlement::Erasure;
use rtdb_value::{error::Result, timestamp::Timestamp, coord::Version};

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
                self.database.apply_lineage_masks().await?;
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
    /// Reads the ancestors' masking marks afresh before rewriting.
    pub(super) async fn revoke_inherited(&mut self) -> Result<()> {
        use sha2::{Digest as _, Sha256};
        self.refresh_ledgers_now().await?;
        for group in self.database.erasure().inherited_revocations_owed() {
            let Some(inventory) = self.database.state().transactions.head().meta.custody_inventory(group) else { continue };
            let digest = Sha256::new().chain_update(b"rtdb.multi/inherited-revocation").chain_update(group).finalize();
            let request = Transact {
                key: digest[..16].to_vec(), require: Vec::new(), window: Window::default(), guards: Vec::new(),
                ops: vec![Op::RevokeCustodyGroup { group, inventory_sha256: inventory.sha256 }],
                otherwise: Vec::new(), requires: Vec::new(), custody_request_digest: None, request_memory: None, anchor: Default::default(),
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
    pub(super) async fn arm_revocation(&self) {
        let Some(sink) = self.database.options.obligation_sink.clone() else { return };
        let state = self.database.state();
        let armed = match state.stream.version(state.head).map(|version| version.0) {
            Ok(through) => {
                let set = ObligationSet { through, obligations: vec![Obligation { due: rtdb_log::Due::Now, reason: ObligationReason::Revoke }] };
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
    /// or no refresh has read them yet. Active reads and writes discover new marks through their ledger refreshes.
    fn inherited_revocation_owed(&self) -> bool {
        self.database.seat.health.prefix().is_some() && (self.database.ledger_reads.revocation_mark().is_none() || !self.inherited_revocations_owed().is_empty())
    }

    /// The custody groups an ancestor's revocation records name, as last read, that the fold still holds live.
    pub(super) fn inherited_revocations_owed(&self) -> Vec<[u8; 16]> {
        let Some(committed) = self.database.seat.health.prefix() else { return Vec::new() };
        let meta = &committed.transactions.head().meta;
        self.database.ledger_reads.current().revoked_groups().iter().copied()
            .filter(|group| meta.custody_group_live(*group).unwrap_or(false))
            .collect()
    }

    /// Publishes the masking evidence descendants need when the shared custody key is destroyed.
    /// The masking mark advances only after the records and their keys are published.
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
        let set = ObligationSet { through: 0, obligations: vec![Obligation { due: rtdb_log::Due::Now, reason: ObligationReason::Collect }] };
        sink.arm(self.database.options.database, &set).await
    }

    async fn owe_custody_destroys(&self, meta: &rtdb_fold_persisted::meta::FoldMeta, groups: &[([u8; 16], rtdb_value::coord::Cut)]) -> Result<()> {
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

    pub(super) fn settle_custody(&self, through: Option<rtdb_value::coord::Cut>) {
        self.database.custody.settle(through);
    }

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

/// Each custody group the database whose fold `meta` is created and has revoked, with the revocation's basis.
fn own_revocations(meta: &rtdb_fold_persisted::meta::FoldMeta) -> impl Iterator<Item = ([u8; 16], rtdb_value::coord::Cut)> + '_ {
    let own = meta.head().basis.database_id();
    meta.custody_revocations().filter(move |(group, _)| meta.custody_origin(*group) == Some(own))
}

impl super::MultiDatabase {
    /// Certifies only bytes read back from the keeper batch, with the key leaf the ciphertext actually opened.
    pub(super) async fn certify_replica(
        &self, writer_epoch: super::AppendAuthority, position: logkeeper_contract::Lsn,
        expected: &Record, digest: [u8; 32],
        recovered: Option<&rtdb_tx::replay::Committed>,
    ) -> Result<()> {
        use rtdb_reclaim::collection::placed::uncertified;
        use rtdb_reclaim::erase::arm::admit_erase_recorded;

        let database = self.options.database;
        let seat = self.db_log.seat().ok_or_else(rtdb_log::no_writer)?;
        let log = &seat.log;
        let segment = match seat.stand().newest_first().find(|segment| position >= segment.genesis.base) {
            Some(segment) => segment.clone(),
            None => log.segment_holding(position).await.map_err(rtdb_log::log_error)?.ok_or_else(uncertified)?,
        };
        let (frame, readback) = self.read_replica_frame(log, &segment, position).await?;
        if frame.digest != digest || &readback != expected { return Err(uncertified()); }
        let checkpoint = match expected {
            Record::RootPublish(root) => Some((root.through.0, root.root)),
            _ => None,
        };
        let erase = match expected {
            Record::EraseRecorded { at, ledger_at, masked_through } => {
                if let Some(marks) = self.options.domain_storage.masking_marks()
                    && marks.read(database).await?.erase.is_none_or(|mark| mark < *masked_through)
                {
                    return Err(uncertified());
                }
                Some(match recovered {
                    None => self.state().transactions.admit_recorded_erase(at.0, *ledger_at, *masked_through)?,
                    Some(state) => {
                        let offset = position.0.checked_sub(state.floor.0).and_then(|offset| usize::try_from(offset).ok());
                        if offset.and_then(|offset| state.records.get(offset)) != Some(expected) { return Err(uncertified()); }
                        let database = rtdb_budget::kernel::log_database_id(*database.as_bytes());
                        admit_erase_recorded(database, at.0, *ledger_at, *masked_through, Some((at.0, Some(Erasure::Pending))))
                            .map_err(|_| uncertified())?
                    }
                })
            }
            _ => None,
        };
        self.options.domain_storage.placed_reclaim(database)?.record_readback(
            writer_epoch.epoch.0, position.0, &frame, checkpoint, erase,
        ).await
    }

    pub(super) async fn read_replica_frame(
        &self, log: &rtdb_log::DatabaseLog, segment: &logkeeper_contract::SegmentRef, position: logkeeper_contract::Lsn,
    ) -> Result<(rtdb_reclaim::collection::placed::ReplicaFrame, Record)> {
        use logkeeper_contract::Refusal;
        use rtdb_log::segment_log::commitment::StoredFrame;
        use rtdb_reclaim::collection::placed::{ReplicaFrame, uncertified};
        use rtdb_tx::log_entry::RecordLog;

        let database = self.options.database;
        if log.database() != database || segment.genesis.db.db != log.db.db { return Err(uncertified()); }
        let page = log.segments.read(segment, position, 1).await.map_err(rtdb_log::log_error)?;
        let [(at, record)] = page.records.as_slice() else { return Err(uncertified()); };
        if *at != position { return Err(uncertified()); }
        let batch = log.segments.plain_batch(segment, position).await.map_err(rtdb_log::log_error)?;
        if page.committed < position || !batch.seal.verifies_batch(&segment.genesis.header()) {
            return Err(rtdb_log::log_error(Refusal::Corrupted));
        }
        let stored = StoredFrame::decode(&record.bytes)?;
        let opened = self.db_log.open_frame(position, record, segment, &batch).await
            .map_err(rtdb_log::segment_log::segment_log_error)?.ok_or_else(uncertified)?;
        let digest = stored.opening.header.digest();
        let decoded = self.db_log.decode(position, &opened)?.record;
        let name = rtdb_unit_store::record_payload::record_object(database, stored.opening.header.address(position)?)?;
        let seal = rtdb_unit_store::unit::UnitHeader::parse(&name, stored.ciphertext)?.seal;
        let mut objects = std::collections::BTreeSet::new();
        match &decoded {
            Record::Tx { objects: named, .. } => objects.extend(named.iter().map(ToString::to_string)),
            Record::Publish(publish) => objects.extend(super::flush::published_keys(publish)?.into_iter().map(|key| key.as_str().to_owned())),
            Record::Pin(pin) => { objects.insert(pin.manifest.to_string()); }
            _ => {}
        }
        let is_restore = matches!(decoded, Record::Restored { .. });
        Ok((ReplicaFrame { digest, seal, objects, is_restore }, decoded))
    }

    pub(super) async fn certify_parked_checkpoint(
        &self, epoch: super::AppendAuthority, log: &rtdb_log::DatabaseLog, image: &rtdb_fold_persisted::placed_roots::ColdImage,
    ) -> Result<()> {
        use rtdb_fold_persisted::placed_roots::ColdRoot;
        use rtdb_reclaim::collection::placed::uncertified;

        let Some(checkpoint) = image.basis.checkpoint() else { return Ok(()); };
        let ColdRoot::Root(root) = image.decode()? else { return Err(uncertified()); };
        if log.database() != self.options.database || checkpoint.db.db != log.db.db
            || checkpoint.through != root.through || !checkpoint.names(&image.root)
            || checkpoint.verify_evidence(log.verifier.as_ref()).is_err()
        {
            return Err(uncertified());
        }
        self.options.domain_storage.placed_reclaim(self.options.database)?
            .record_checkpoint(epoch.epoch.0, root.root_publish.through.0, root.root_publish.root).await
    }

    pub(super) async fn recover_reclaim_history(&self, epoch: super::AppendAuthority) -> Result<()> {
        use rtdb_reclaim::collection::placed::uncertified;

        let state = self.state();
        let registers = self.options.domain_storage.placed_reclaim(self.options.database)?;
        let history = registers.history().await?.ok_or_else(uncertified)?;
        for (offset, record) in state.records.iter().enumerate() {
            let at = logkeeper_contract::Lsn(state.floor.0 + offset as u64);
            if !history.needs_readback(at.0) { continue; }
            let digest = state.frame_digests(at, at).and_then(|bytes| bytes.try_into().ok()).ok_or_else(uncertified)?;
            self.certify_replica(epoch, at, record, digest, Some(state)).await?;
        }
        self.certify_applied_cut(epoch, state.records.last()).await
    }

    pub(super) async fn certify_applied_cut(&self, epoch: super::AppendAuthority, record: Option<&Record>) -> Result<()> {
        let state = self.state();
        let through = state.head.0;
        let registry = self.options.domain_storage.placed_reclaim(self.options.database)?;
        let Some(history) = registry.history().await? else { return Ok(()); };
        if !history.has_frame(through) { return Ok(()); }
        let erases_settled = state.transactions.pending_erasure().is_none() && state.transactions.recover_pending().is_none();
        let intake = if history.source_at(through).is_some() { None } else { self.intake_at(&history, record)? };
        if erases_settled || intake.is_some() {
            registry.record_applied(epoch.epoch.0, through, intake.as_ref(), erases_settled).await?;
        }
        Ok(())
    }

    fn intake_at(
        &self, history: &rtdb_reclaim::collection::placed::PlacedHistory, record: Option<&Record>,
    ) -> Result<Option<rtdb_reclaim::collection::placed::SourceCut>> {
        use rtdb_fold_persisted::meta::FoldMetaEffect;
        use rtdb_reclaim::collection::placed::SourceCut;
        use rtdb_tx::transact::{Effect, TransactionRecord};

        let state = self.state();
        let through = state.head.0;
        let meta = &state.transactions.head().meta;
        let Some(binding) = meta.source_binding() else {
            return Ok(Some(SourceCut::Unbound));
        };
        if binding.owner != self.options.database.into_bytes() {
            return Ok(Some(SourceCut::Inherited { owner: binding.owner, binding: binding.bound_at }));
        }
        let Some(cursor) = meta.source_cursor().filter(|_| !binding.rewound) else { return Ok(None); };
        let advanced = if let Some(Record::Tx { payload, .. }) = record
            && let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)?
        {
            !tx.needs_terminal() && tx.effects().iter().any(|effect| matches!(effect,
                Effect::Meta(FoldMetaEffect::AdvanceSource { bound_at, .. }) if *bound_at == binding.bound_at))
        } else {
            false
        };
        let complete = match cursor {
            rtdb_format::source::SourceCursor::Pg(rtdb_format::source::PgPosition::Snapshot { .. }) => false,
            rtdb_format::source::SourceCursor::Pg(rtdb_format::source::PgPosition::Stream { .. }) => true,
            rtdb_format::source::SourceCursor::Partitions(partitions) => !partitions.is_empty() && binding.snapshot_until.as_ref()
                .map_or(Ok(true), |required| cursor.advanced_by(required).map(|combined| &combined == cursor))?,
        };
        if !complete { return Ok(None); }
        let inventory = SourceCut::External { binding: binding.bound_at, read_through: cursor.clone() };
        Ok((advanced || history.last_intake(through) == Some(&inventory)).then_some(inventory))
    }
}
