use std::sync::Arc;

use rtdb_fold_core::erasure::LineageErasures;
use rtdb_value::{coord::Version, error::{Anomaly, Result}, timestamp::Timestamp};
use uuid::Uuid;

use super::{HeadState, WriterCore};

pub struct ErasureView<'a> {
    pub(super) database: &'a WriterCore,
}

impl WriterCore {
    pub fn erasure(&self) -> ErasureView<'_> {
        ErasureView { database: self }
    }
}

pub struct ErasureWork<'a> {
    pub(super) database: &'a mut WriterCore,
}

impl WriterCore {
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
        let chain = match self.database.chain_of(ancestors).await {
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
                    self.database.options.reclaim.run_erasures(&time, issuer).await?;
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

    /// Holds the fork family's closure before a write decision: re-reads afresh the masking mark of every other
    /// database of this database's lineage chain, its ancestors and the lost ids it succeeds, and their ledgers where a
    /// mark moved, so the decision reads every erase by unit the family root acknowledged before it (its entry is
    /// written and its mark raised ahead of the acknowledgement). A database whose chain is itself alone reads its own
    /// closures from its own log's markers and reads nothing here.
    pub(crate) async fn hold_family_closure(&mut self) -> Result<()> {
        let own = *self.database.options.database.as_bytes();
        if self.database.erasure_reader.read_mark().is_some_and(|mark| mark.0.iter().all(|(database, _)| *database == own)) {
            return Ok(());
        }
        self.refresh_ledgers_now().await?;
        self.resolve_family_erasures().await
    }

    /// Resolves every erase by unit another database of this database's fork family issued that its own ledger has not
    /// resolved yet (`spec/erasure.allium` `EveryMemberResolvesTheFamilyErase`): one resolution per family erase,
    /// committed in this database's log, erasing exactly the versions of its own history that carry one of the erase's
    /// units, then its own ledger entry written and its masking mark raised past it. A write this database decided
    /// before the resolution is ordered before it in its log, so the resolution erases what it landed; one decided
    /// after it is refused by the closure. Without a writer, nothing: the next writer resolves before it decides or
    /// serves a fresh read.
    pub(crate) async fn resolve_family_erasures(&mut self) -> Result<()> {
        if self.database.write_state.writer.is_none() || self.database.erasure_reader.current().unresolved().is_empty() {
            return Ok(());
        }
        // A database of shards resolves through home's writer, over every shard's rows, as a global record of home's
        // stream (SHARD-v2 R5c). Until its shard runtime runs, its one stream's pipeline holds home's rows alone, so
        // nothing resolves yet: the first pass after the shards start does, and a read is refused until it has.
        let sharded = self.database.is_sharded();
        if !sharded && self.database.options.shards.get() > 1 {
            return Ok(());
        }
        self.finish_owed_erasure().await?;
        let resolved = async {
            for erase in self.database.erasure_reader.current().unresolved() {
                let resolution = rtdb_tx::request::FamilyResolution { erase };
                let receipt = if sharded {
                    self.database.plane().resolve_family(self.database, &resolution).await?
                } else {
                    Box::pin(self.database.writes().apply_resolution(&resolution)).await?
                };
                self.database.erasure().ensure_owed_ledger_entry(receipt.basis.position()).await?;
            }
            self.refresh_ledgers_now().await?;
            self.database.publish_exact_mirror();
            Ok(())
        }.await;
        self.database.erasure().report_due().await;
        resolved
    }

    /// Refuses a read of this database while its chain holds a family erase its own ledger has not resolved and it has
    /// no writer to resolve it: the versions of its own history carrying the erase's units are not masked yet, and no
    /// read shows them. The refusal is retryable, and a writer resolves before it serves.
    pub(crate) fn require_family_resolved(&self) -> Result<()> {
        require_resolved(&self.database.erasure_reader.current())
    }

    async fn refresh_ledgers_reading(&mut self, ancestor_marks: rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks) -> Result<()> {
        let ancestors = self.database.seat.health.prefix().map(|state| state.transactions.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect()).unwrap_or_default();
        let chain = self.database.chain_of(ancestors).await?;
        let erasures = self.database.erasure_reader.refresh(
            &chain, self.database.options.erase_ledger_bytes, ancestor_marks,
        ).await?;
        // The shards' flushes mask their files under what was read here (SHARD-v1 §8); nothing runs at N = 1.
        if self.database.is_sharded() {
            self.database.plane().erasures(self.database, Arc::clone(&erasures), self.database.erasure_reader.read_mark());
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
                self.resolve_family_erasures().await?;
                self.database.apply_lineage_masks().await?;
                Ok(())
            }.await;
            self.database.erasure().report_due().await;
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
            if let Some(marks) = self.database.options.masking_marks.as_ref()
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
            self.database.erasure().report_due().await;
            finished
        }).await
    }

    /// Restarts this writer's reads over the files' successors: an erase pass punctured a file its view still names,
    /// which a reader whose view follows its successors from now on reads through the replacement.
    pub(super) async fn follow_successors(&mut self) -> Result<()> {
        let head = self.database.catalogs.following(self.database.state().transactions.head().clone());
        let resident: Vec<_> = head.catalog().tables().filter(|table| head.catalog().is_resident(table)).cloned().collect();
        let followed = head.make_resident(&resident).await?;
        self.database.seat.health.ready_mut().ok_or_else(rtdb_log::no_writer)?.transactions.rebase(followed)?;
        let pipeline = self.database.write_view().new_pipeline()?;
        self.database.write_state.writer.as_mut().ok_or_else(rtdb_log::no_writer)?.pipeline = pipeline;
        Ok(())
    }
}

fn require_resolved(masks: &rtdb_fold_core::erasure::LineageErasures) -> Result<()> {
    if masks.unresolved().is_empty() { return Ok(()); }
    Err(Anomaly::from_code(crate::errors::FAMILY_ERASE_UNRESOLVED,
        "This database has not yet resolved an erase by unit its fork family's root issued"))
}

/// One observation of the marked family prefix, with the serving rule of the member that read it.
pub enum ReadMasks {
    Unsharded(Arc<LineageErasures>),
    Placed(Arc<LineageErasures>),
}

impl ReadMasks {
    /// Observing a closure advance does not open any row or require a resolution.
    pub fn observed(&self) -> &Arc<LineageErasures> {
        match self {
            Self::Unsharded(masks) | Self::Placed(masks) => masks,
        }
    }

    /// Placed data still requires the member's resolution during the shard cutover.
    pub fn admit(self) -> Result<Arc<LineageErasures>> {
        match self {
            Self::Unsharded(masks) => Ok(masks),
            Self::Placed(masks) => {
                require_resolved(&masks)?;
                Ok(masks)
            }
        }
    }
}

#[cfg(test)]
#[test]
fn placed_feed_observes_a_new_ancestor_mask_before_its_owner_resolves() {
    let captured = LineageErasures::default();
    let mut issuer = LineageErasures::default();
    issuer.issue_family([1; 16], 4, [[2; 32]]);
    let mut current = captured.clone();
    current.extend_inherited(&issuer);

    let placed = ReadMasks::Placed(Arc::new(current.clone()));
    let observed = Arc::clone(placed.observed());
    assert!(placed.observed().inherited_unit_masks_advanced_since(&captured));
    assert_eq!(placed.admit().unwrap_err().code, crate::errors::FAMILY_ERASE_UNRESOLVED);

    current.resolve([1; 16], 4);
    let resolved = ReadMasks::Placed(Arc::new(current));
    assert!(!resolved.observed().inherited_unit_masks_advanced_since(&observed));
    assert!(resolved.admit().is_ok());
}

impl WriterCore {
    /// During the R52 cutover, a placed database still requires the shard owners' R5c resolution.
    pub(super) fn needs_shard_read_resolution(&self) -> bool {
        self.is_sharded() || self.seat.health.prefix().is_some_and(|state| {
            !state.transactions.head().meta.shard_placement().is_absent()
        })
    }
}

impl ErasureView<'_> {
    pub(super) async fn admit_erase_ancestry(
        &self, request: &rtdb_tx::transact::GuardedWrite,
    ) -> Result<rtdb_tx::transact::GuardedWrite> {
        use logkeeper_contract::{EndCause, Head, Refusal};
        use rtdb_unit_store::reclaim_ledger::CollectionRecords;

        let mut request = request.clone();
        let ancestors = self.database.state().transactions.head().meta.ancestors();
        if ancestors.is_empty() || !request.adapter_submit().is_some_and(|(_, submit)| submit.erases()) {
            return Ok(request);
        }
        let log = self.database.db_log.seat().map(|seat| &seat.log)
            .or_else(|| self.database.seat.fresh.as_ref().map(|fresh| fresh.log())).ok_or_else(rtdb_log::no_writer)?;
        let records = CollectionRecords::new(self.database.options.domain_objects.as_ref());
        for ancestor in ancestors {
            let id = Uuid::from_bytes(ancestor.database_id);
            if records.is_disposed(id).await? { continue; }
            let mut probe = log.sibling(id);
            let mut visited = Vec::new();
            loop {
                if visited.contains(&probe.db) {
                    return Err(rtdb_log::log_error(Refusal::Corrupted));
                }
                visited.push(probe.db.clone());
                let head = probe.head().await.map_err(rtdb_log::log_error)?;
                probe.check_head(&head.value).map_err(rtdb_log::log_error)?;
                match head.value {
                    Head::End { cause: EndCause::Moved { to }, .. } => {
                        probe.db.pool = to.0;
                        probe.db.db = to.1;
                    }
                    Head::End { .. } => break,
                    Head::Hot { .. } | Head::Cold(_) => return Ok(request),
                }
            }
        }
        request = request.with_closed_ancestors();
        Ok(request)
    }


    /// Reads the chain without the ancestor mark lease. Historical reads can use the durable masks even when their
    /// captured replica has not folded the corresponding log records.
    pub(super) async fn read_masks(&self) -> Result<ReadMasks> {
        let state = self.database.seat.health.prefix().ok_or_else(rtdb_log::no_writer)?;
        let ancestors = state.transactions.head().meta.ancestors().iter()
            .map(|ancestor| Uuid::from_bytes(ancestor.database_id)).collect();
        let chain = self.database.chain_of(ancestors).await?;
        let masks = self.database.erasure_reader.refresh(
            &chain, self.database.options.erase_ledger_bytes,
            rtdb_fold_persisted::ledger::erase_ledger::AncestorMarks::Fresh,
        ).await?;
        if self.database.needs_shard_read_resolution() {
            Ok(ReadMasks::Placed(masks))
        } else {
            Ok(ReadMasks::Unsharded(masks))
        }
    }

    /// Writes the owed ledger entry when the writer that committed the erase stopped before writing it, and always
    /// publishes its keys and advances and verifies its masking mark so recovery re-drives publication and marking.
    pub(super) async fn ensure_owed_ledger_entry(&self, position: u64) -> Result<()> {
        let ledger = self.database.erase_ledger();
        let written = ledger.listed().await?;
        if !written.contains(&position) {
            self.write_ledger_entry(&ledger, position).await?;
        }
        self.arm_family_resolution(position).await?;
        self.arm_after_erase(position).await?;
        ledger.publish_and_mark(position).await?;
        Ok(())
    }

    /// Writes the ledger entry the erase this writer committed at `position` owes, sealed as a publication of its own in
    /// the database's fork family, and advances the database's masking mark to it; nothing where it owes none. A
    /// retry rewrites the same entry.
    pub(super) async fn write_owed_ledger_entry(&self, position: u64) -> Result<()> {
        if self.database.state().transactions.owed_notice().is_some_and(|owed| owed.at().0 == position) {
            let ledger = self.database.erase_ledger();
            self.write_ledger_entry(&ledger, position).await?;
            self.arm_family_resolution(position).await?;
            self.arm_after_erase(position).await?;
            ledger.publish_and_mark(position).await?;
        }
        Ok(())
    }

    async fn arm_family_resolution(&self, position: u64) -> Result<()> {
        let Some(reporter) = &self.database.options.due_reporter else { return Ok(()) };
        let issuer = self.database.options.database;
        let entry = rtdb_fold_persisted::ledger::erase_ledger::entry(
            self.database.store.as_ref(), &self.database.options.domain, issuer, position,
        ).await?;
        if !entry.units.is_empty() && entry.resolves.is_empty() {
            reporter.arm_family_resolution(issuer, position).await?;
        }
        Ok(())
    }

    /// Arms each follow-up the erase at `position` owes as a due of this database targeted at the owner that owes it
    /// (SHARD-v2 R52, R53): a router retirement where its entry names router models, and a kept-total confirmation of each
    /// shard database where it kept totals ([`AfterErase::owed`]). The owners are read from home's placement, the one the
    /// entry's shard databases were read from; at N = 1 the one owner is unsharded. The due runner fires each at its
    /// owner's writer, so nothing else wakes the database for them. Armed before the masking mark passes the erase, so a
    /// writer that stops in between arms them again; arming one again arms the same due.
    async fn arm_after_erase(&self, position: u64) -> Result<()> {
        use crate::due::{AfterErase, ErasureOwners};
        let Some(reporter) = &self.database.options.due_reporter else { return Ok(()) };
        let issuer = self.database.options.database;
        let entry = rtdb_fold_persisted::ledger::erase_ledger::entry(
            self.database.store.as_ref(), &self.database.options.domain, issuer, position,
        ).await?;
        let model_table = rtdb_tx::typed::routers::router_models_table();
        let routers = entry.tables.iter().any(|(table, _)| *table == model_table);
        let owners = ErasureOwners::of(self.database.state().transactions.head().meta.shard_placement());
        let shards = entry.shards().into_iter().collect();
        for after in AfterErase::owed(issuer, position, routers, !entry.kept_totals.is_empty(), &shards, &owners) {
            reporter.arm_after_erase(issuer, after).await?;
        }
        Ok(())
    }

    /// The entry the erase at `position` owes, derived from the committed record this writer folded, written through
    /// the database's one ledger writer.
    async fn write_ledger_entry(&self, ledger: &rtdb_fold_persisted::ledger::erase_ledger::EraseLedger, position: u64) -> Result<()> {
        let owed = self.database.state().transactions.owed_notice().filter(|owed| owed.at().0 == position)
            .ok_or_else(|| Anomaly::from_code(rtdb_fold_persisted::errors::ERASE_LEDGER, format!("The erase at {position} has no ledger notice")))?;
        let Some(erase_by) = rtdb_reclaim::open_deadline(self.database.state().transactions.head().meta.erase_by(position)) else {
            return Err(Anomaly::from_code(rtdb_fold_persisted::errors::ERASE_LEDGER, format!("The erase at {position} has no open legal deadline")));
        };
        let (store, database) = (self.database.store.as_ref(), self.database.options.database);
        let scope: Vec<uuid::Uuid> = std::iter::once(database)
            .chain(rtdb_unit_store::crypt::lineage::descendants(store, database).await?).collect();
        // Each shard stream's database holds rows of its own the erase reaches (SHARD-v2 §2); none at N = 1.
        let shards: Vec<uuid::Uuid> = self.database.state().transactions.head().meta.shard_placement().own_streams()
            .map(|(_, stream)| stream.database()).collect();
        let source_cursor = self.database.state().transactions.head().meta.source_cursor().cloned();
        let publication = self.database.flush_read().publications()?.publication();
        ledger.write_with_kept_totals(publication.store.as_ref(), rtdb_fold_persisted::ledger::erase_ledger::OwedEntry {
            position, t_e: owed.t_e(), erase_by, erased: owed.erased(), versions: owed.versions(), units: owed.units(),
            resolves: owed.resolves(), scope, shards,
            source_cursor, inflight: self.database.options.erase_inflight,
        }, owed.kept_totals().clone()).await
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
        let head = head.with_lineage_erasures(self.database.erasure_reader.current());
        let Some(ledgers) = self.database.erasure_reader.read_mark() else { return head };
        head.with_erasure_reader(
            Arc::clone(&self.database.erasure_reader),
            ledgers,
            self.database.options.erase_ledger_bytes,
        )
    }

    /// The δ_e of the erase at `erase`: its folded legal deadline; one whose deadline has passed is due now. Refuses
    /// where the fold holds none, as for an erase inherited through a fork.
    pub(super) fn erasure_deadline(&self, erase: Version) -> Result<Timestamp> {
        let deadline = self.database.state().transactions.head().meta.erase_by(erase.0);
        rtdb_reclaim::retirement_deadline(deadline).ok_or_else(|| rtdb_value::error::Anomaly::from_code(
            crate::errors::ERASURE_DEADLINE_UNKNOWN, format!("The erase at {} has no legal deadline", erase.0),
        ))
    }

    /// Derives this database's whole [`crate::due::DueSet`] at its folded head via Pass D's pure
    /// [`rtdb_reclaim::due_items`] (`DueItem::{Erase, Collect, Dispose}`).
    pub async fn due_report(
        &self,
        root_moved: bool,
        disposition: crate::due::Disposition,
    ) -> Result<(crate::due::ReportPosition, crate::due::DueSet)> {
        let state = self.database.state();
        let through = state.stream.version(state.head)?.0;
        let head_version = self.database.seat.epoch.map_or(0, |a| a.epoch.0);
        let meta = &state.transactions.head().meta;
        let database = self.database.options.database;
        let owed_erases = meta
            .earliest_erase_by(u64::MAX)
            .map(|due| (database, due))
            .into_iter()
            .collect();
        let collection_pending = root_moved || match (meta.raised_floor(), self.database.db_log.seat()) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(raised), Some(seat)) => {
                let history = seat.log.observe_head().await.and_then(|head| {
                    rtdb_log::restorable_floor::RetainedHistory::from_head(&head.head)
                });
                history.map_or(true, |history| {
                    history.in_force.time_micros.is_none_or(|time| time < raised.time.0)
                        || history.collected_before < raised.position.min(history.in_force.position)
                })
            }
        };
        let evidence = rtdb_reclaim::DueEvidence {
            database,
            owed_erases,
            collection_pending,
            ending: None,
            disposal_remaining: false,
        };
        let extra = crate::due::DeriveInput {
            earliest_pin_expiry_micros: meta.live_pins(None).map(|(_, pin)| pin.expires.0).min(),
            row_expiry_micros: self.database.row_expiry_due(),
            runnable_source: if disposition == crate::due::Disposition::Parked {
                crate::due::SourceDemand::from_register(meta.source_register(), *database.as_bytes())
            } else {
                None
            },
            pending_releases: meta.source_register().pending_releases.values().cloned().collect(),
            final_lease_release: meta.source_register().final_lease_release(),
            ..crate::due::DeriveInput::default()
        };
        let set = crate::due::derive_from_reclaim(&evidence, &extra, disposition);
        Ok((crate::due::ReportPosition::sealed(head_version, through), set))
    }

    /// Reports this database's current [`crate::due::DueSet`] to Pass C's [`crate::due::DueReporter`].
    /// A failure is logged as an incident rather than the caller's error: the commit is durable and
    /// the next reclaim pass or control-plane tend reports again.
    pub(super) async fn report_due(&self) {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return };
        let reported = match self.due_report(false, crate::due::Disposition::Serving).await {
            Ok((position, set)) => reporter.report(self.database.options.database, position, &set).await,
            Err(error) => Err(error),
        };
        if let Err(error) = reported {
            tracing::error!(
                metric = "rtdb_obligation_arm_failed", db_id = %self.database.options.database, %error,
                "The control plane did not accept this database's due report",
            );
        }
    }

    /// Reports an immediate Erase due item for `issuer` through Pass C's [`crate::due::DueReporter`]
    /// via [`rtdb_reclaim::due_items`]. Answers whether the control plane accepted it.
    pub(super) async fn arm_erasure(&self, issuer: Uuid) -> bool {
        let Some(reporter) = self.database.options.due_reporter.clone() else { return false };
        let evidence = rtdb_reclaim::DueEvidence {
            database: issuer,
            owed_erases: vec![(issuer, Timestamp(0))],
            collection_pending: false,
            ending: None,
            disposal_remaining: false,
        };
        let set = crate::due::derive_from_reclaim(
            &evidence,
            &crate::due::DeriveInput::default(),
            crate::due::Disposition::Serving,
        );
        match reporter.report(issuer, crate::due::ReportPosition::cover(0), &set).await {
            Ok(()) => true,
            Err(error) => {
                tracing::error!(code = %error.code, %issuer, database = %self.database.options.database,
                    "An erase job that failed for this database's root could not be re-armed");
                false
            }
        }
    }
}
