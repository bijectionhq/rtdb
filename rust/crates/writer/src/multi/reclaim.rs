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
        let owned = match binding {
            rtdb_source_state::SourceBinding::Inherited { owner, .. } => {
                return Ok(Some(SourceCut::Inherited { owner: *owner, binding: 0 }));
            }
            rtdb_source_state::SourceBinding::Owned(owned) => owned,
        };
        if owned.owner != self.options.database.into_bytes() {
            return Ok(Some(SourceCut::Inherited { owner: owned.owner, binding: owned.bound_at }));
        }
        let Some(cursor) = meta
            .source_cursor()
            .filter(|_| owned.state == rtdb_source_state::OwnedBindingState::Running)
        else {
            return Ok(None);
        };
        let advanced = if let Some(Record::Tx { payload, .. }) = record
            && let TransactionRecord::Tx(tx) = TransactionRecord::decode(payload)?
        {
            !tx.needs_terminal() && tx.effects().iter().any(|effect| matches!(effect,
                Effect::Meta(FoldMetaEffect::AdvanceSource { bound_at, .. }) if *bound_at == owned.bound_at))
        } else {
            false
        };
        let complete = owned
            .frontier
            .as_ref()
            .is_some_and(|frontier| !frontier.cursor_below(Some(cursor)));
        if !complete { return Ok(None); }
        let inventory = SourceCut::External { binding: owned.bound_at, read_through: cursor.clone() };
        Ok((advanced || history.last_intake(through) == Some(&inventory)).then_some(inventory))
    }
}
