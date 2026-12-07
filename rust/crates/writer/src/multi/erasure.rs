use rtdb_fold_persisted::meta::FoldMetaView;
use std::sync::Arc;

use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use rtdb_store::directory::obligations::{Obligation, ObligationReason, ObligationSet};
use super::{HeadState, MultiDatabase};

pub struct ErasureView<'a> {
    pub(super) database: &'a MultiDatabase,
}

impl MultiDatabase {
    pub fn erasure(&self) -> ErasureView<'_> {
        ErasureView { database: self }
    }
}

pub struct ErasureWork<'a> {
    pub(super) database: &'a mut MultiDatabase,
}

impl MultiDatabase {
    pub fn erasure_work(&mut self) -> ErasureWork<'_> {
        ErasureWork { database: self }
    }
}

impl ErasureWork<'_> {
    /// Records that versions masked under `mark` now sit in this database's files, unrooted until its next publish.
    pub(crate) fn masked_under(&mut self, mark: &rtdb_fold_core::erasure::LedgerMark) {
        self.database.flush_cut.unrooted = Some(match self.database.flush_cut.unrooted.take() {
            Some(unrooted) => unrooted.earliest(mark),
            None => mark.clone(),
        });
    }

    /// Covers this database's newest root for every erase of its chain newer than what its unrooted versions were
    /// masked under: an entry written while a cut uploaded, or after a job was planned, is run by this writer for its
    /// own new root, since the issuer's Erasure timer does not know the root exists.
    ///
    /// An issuer whose run fails gets an Erasure due item, due now, so that its job runs again without waiting for the
    /// issuer's own next pass; where none can be armed, the mark is kept for this writer's next root.
    pub(crate) async fn cover_unrooted(&mut self) -> Result<()> {
        let Some(mark) = self.database.flush_cut.unrooted.take() else { return Ok(()) };
        let ancestors = self.database.state().transactions.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = match self.database.options.domain_storage.chain_of(self.database.options.database, ancestors).await {
            Ok(chain) => chain,
            Err(error) => {
                self.database.flush_cut.unrooted = Some(mark);
                return Err(error);
            }
        };
        let mut failed = None;
        for issuer in chain {
            let ran = async {
                let newest = rtdb_fold_persisted::ledger::erase_ledger::listed(self.database.store.as_ref(), &self.database.options.domain, issuer).await?.last().copied();
                if rtdb_reclaim::needs_masking(newest, mark.newest(*issuer.as_bytes())) {
                    let time = self.database.keeper_time_source().ok_or_else(rtdb_log::no_writer)?;
                    self.database.options.domain_storage.run_erasures(&time, issuer).await?;
                }
                Ok::<_, Anomaly>(())
            }.await;
            if let Err(error) = ran {
                if !self.database.erasure().arm_erasure(issuer).await {
                    self.database.flush_cut.unrooted = Some(mark.clone());
                }
                failed.get_or_insert(error);
            }
        }
        failed.map_or(Ok(()), Err)
    }

    /// Re-reads the erase ledgers of this database's lineage chain, those of its ancestors and of the lost database ids
    /// it succeeds, whose entries issued after the fork still cover it: what a fresh read and a flush cut start from.
    /// An ancestor's masking reaches it within [`rtdb_unit_store::keyrings::L_KEY`].
    pub(crate) async fn refresh_ledgers(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks::Leased).await
    }

    /// [`Self::refresh_ledgers`], reading every ancestor's masking mark afresh: what a flush cut, a root and a due
    /// item's pass read, so that no object written holds a version an acknowledged erase hides.
    pub(crate) async fn refresh_ledgers_now(&mut self) -> Result<()> {
        self.refresh_ledgers_reading(rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks::Fresh).await
    }

    async fn refresh_ledgers_reading(&mut self, ancestor_marks: rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks) -> Result<()> {
        let ancestors = self.database.seat.health.prefix().map(|state| state.transactions.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        let chain = self.database.options.domain_storage.chain_of(self.database.options.database, ancestors).await?;
        let marks = self.database.options.domain_storage.masking_marks();
        let resolver = self.database.erasure().predicate_resolver();
        let erasures = self.database.ledger_reads.refresh(
            self.database.store.as_ref(), &self.database.options.domain, self.database.options.database, &chain, self.database.options.erase_ledger_bytes, marks.as_ref(),
            ancestor_marks, resolver.as_ref().map(|resolver| resolver as &dyn rtdb_fold_persisted::ledger::erase_ledger::PredicateResolver),
        ).await?;
        // The shards' flushes mask their files under what was read here (SHARD-v1 §8); nothing runs at N = 1.
        if let Some(sharded) = self.database.sharded.as_deref() {
            sharded.erasures(Arc::clone(&erasures), self.database.ledger_reads.read_mark());
        }
        if let Some(writer) = self.database.write_state.writer.as_mut() {
            writer.pipeline.set_lineage_erasures(erasures);
        }
        self.database.publish_exact_mirror();
        Ok(())
    }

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

    /// Writes any owed erase ledger entry, publishes its keys, advances the masking mark, and refreshes the ledgers
    /// before acknowledging or opening writes; repeatable.
    pub(super) async fn finish_owed_erasure(&mut self) -> Result<()> {
        Box::pin(async move {
            let Some(position) = self.database.state().transactions.owed_notice().map(|owed| owed.at().0) else {
                return Ok(());
            };
            if let Some(marks) = self.database.options.domain_storage.masking_marks()
                && marks.read(self.database.options.database).await?.erase.is_some_and(|at| at >= position)
            {
                return Ok(());
            }
            let finished = async {
                self.database.erasure().ensure_owed_ledger_entry(position).await?;
                self.refresh_ledgers_now().await?;
                self.database.publish_exact_mirror();
                Ok(())
            }.await;
            self.database.erasure().arm_obligations().await;
            finished
        }).await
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
    /// How work in flight on this database is held to the erases acknowledged since it opened: the cell's `T_INFLIGHT`,
    /// which an erase records when its entry is written, and the keeper time its deadlines are judged by.
    pub fn erase_inflight(&self) -> (rtdb_fold_core::erasure::EraseInflight, Option<rtdb_log::KeeperTime>) {
        (self.database.options.erase_inflight, self.database.keeper_time_source())
    }

    /// The `T_INFLIGHT` this database's erase at `position` recorded, which its receipt states; the cell's bound now
    /// for one whose entry is not written yet, which has answered no receipt.
    pub async fn recorded_inflight(&self, position: u64) -> Result<rtdb_fold_core::erasure::EraseInflight> {
        let (store, domain, database) = (self.database.store.as_ref(), self.database.options.domain.as_str(), self.database.options.database);
        // A timed erase's receipt follows its record by one position.
        for at in [position, position.saturating_sub(1)] {
            if let Some(entry) = rtdb_fold_persisted::ledger::erase_ledger::written_entry(store, domain, database, at).await? {
                return entry.inflight();
            }
        }
        Ok(self.database.options.erase_inflight)
    }

    /// `head` reading under the lineage erasures as last read, and re-reading its ancestors' masking once afresh for a
    /// key they do not explain.
    pub(super) fn masked(&self, head: &HeadState) -> HeadState {
        let head = head.with_lineage_erasures(self.database.ledger_reads.current());
        let (Some(marks), Some(ledgers)) =
            (self.database.options.domain_storage.masking_marks(), self.database.ledger_reads.read_mark())
        else { return head };
        head.with_remask(Arc::new(rtdb_fold_persisted::ledger::erase_ledger::AncestorRemask {
            store: Arc::clone(&self.database.store), marks, own: self.database.options.database, ledgers,
            limit: self.database.options.erase_ledger_bytes,
        }))
    }

    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Version) -> Result<Timestamp> {
        let deadline = self.database.state().transactions.head().meta.erase_by(erase.0);
        rtdb_reclaim::retirement_deadline(deadline).ok_or_else(|| rtdb_value::error::Anomaly::fault(
            "rtdb.multi/erasure-deadline-unknown", format!("The erase at {} has no legal deadline", erase.0),
        ))
    }

    /// Arms an Erasure due item for `issuer`, due now: its erase job runs on the pool's next timer pass. Answers
    /// whether the control plane holds it.
    pub(super) async fn arm_erasure(&self, issuer: Uuid) -> bool {
        let Some(sink) = self.database.options.obligation_sink.clone() else { return false };
        let set = ObligationSet { through: 0, obligations: vec![Obligation { due: rtdb_log::Due::Now, reason: ObligationReason::Erase }] };
        match sink.arm(issuer, &set).await {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(code = %error.code, %issuer, database = %self.database.options.database,
                    "An erase job that failed for this database's root could not be re-armed");
                false
            }
        }
    }
}
