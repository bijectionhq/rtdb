use std::{collections::BTreeSet, sync::Arc};

use bytes::Bytes;
use logkeeper_contract::Lsn;
use rtdb_blob::key::ObjectKey;
use rtdb_fold_persisted::{
    cow_tree::{AllocatedPageStore, PageReader},
    history::{StagingPageReader, StagingRoot},
};
use rtdb_format::cow_page::{PageDescriptor, RootRef};
use rtdb_unit_store::{
    allocation::ObjectAllocator, keyrings::KeyringRegions,
    reclaim_ledger::{CollectionRecords, StagedPayloadKey}, unit_name::UnitName, unit_store::UnitStore,
};
use rtdb_value::{error::Result, object::PhysicalObjectName, unit_digest::ProtectedUnits};
use uuid::Uuid;

use super::super::flush::Publication;
use super::{Anomaly, ConflictKind, DecisionVisibility, Kind, PublicationAdmission, Receipt, RequestKind, Timestamp, TransactState, TransactionOrder, WriterCore, misanswered, no_writer};

/// Passive page allocation during one ordered edit of the staging root.
pub(super) struct PublicationPages {
    reader: Arc<UnitStore>,
    output: Publication,
    allocator: ObjectAllocator,
    database: Uuid,
    epoch: u64,
    lineage: rtdb_keys::names::LineageId,
    next: Lsn,
}

/// Retires the key custody of every protected staged payload `database` claimed under a writer epoch at or below `epoch` that
/// no root of `roots` references (R37): the one staging root at N = 1, every owner's in a database of shards (SHARD-v2 R37,
/// R57 §7), where a part lives at the owner of its cells, a handoff installs it at the receiver before the giver retires it,
/// and a seat appends what home posted it. A payload any root names keeps its key; a newer writer's claim is left to that
/// writer; a custody record of another lineage is refused.
pub(in crate::pipeline) async fn retire_unheld_payloads(
    store: &Arc<UnitStore>, database: Uuid, epoch: u64, lineage: rtdb_keys::names::LineageId, roots: &[StagingRoot],
) -> Result<()> {
    let records = CollectionRecords::new(store);
    let mut after = None;
    let mut held: Option<BTreeSet<PhysicalObjectName>> = None;
    loop {
        let (page, next) = records.staged_payload_page(database, after.as_ref()).await?;
        if held.is_none() && !page.is_empty() {
            let reader = StagingPageReader::new(store);
            let mut every = BTreeSet::new();
            for root in roots {
                every.extend(root.protected_payloads(&reader).await?);
            }
            held = Some(every);
        }
        for payload in page {
            if payload.epoch > epoch || held.as_ref().is_some_and(|held| held.contains(&payload.address)) {
                continue;
            }
            if payload.seal.lineage != lineage {
                return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_unit_store::errors::COLLECTION_KEY, "The staged payload key belongs to another lineage"));
            }
            records.retire_staged_payload(database, payload).await?;
        }
        let Some(cursor) = next else { return Ok(()); };
        after = Some(cursor);
    }
}

impl WriterCore {
    /// The caller holds the single-log order point after settling all ambiguous appends.
    /// Compare custody with the installed root so a prepared edit, lost reply or older checkpoint cannot retire a live part.
    pub(in crate::pipeline) async fn retire_staged_payload_keys(&self) -> Result<()> {
        if self.is_sharded() || self.options.shards.get() != 1 { return Ok(()); }
        let authority = self.authority()?;
        if !self.flush_read().settled_for_flush(authority)? { return Err(rtdb_log::no_writer()); }
        let root = self.state().transactions.head().meta.staging_root().clone();
        retire_unheld_payloads(&self.store, self.options.database, authority.epoch.0, self.options.units.lineage(), &[root]).await
    }

    /// Removes active parts that carry a unit closed by an ordered erase, then settles their keys and orphan allocations.
    pub(in crate::pipeline) async fn discard_stages_closed_at(&mut self, position: u64) -> Result<()> {
        if self.is_sharded() || self.options.shards.get() != 1 { return Ok(()); }
        let Some(owed) = self.state().transactions.owed_notice().filter(|owed| owed.at().0 == position) else {
            return Ok(());
        };
        let closed: std::collections::BTreeSet<_> = owed.units().iter().copied()
            .map(rtdb_value::unit_digest::UnitDigest).collect();
        if closed.is_empty() { return Ok(()); }
        let pages = self.publication_pages()?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let root = self.state().transactions.head().meta.staging_root();
        if let Some(removal) = directory.discard_closed_units(root, &closed).await? {
            pages.finish().await?;
            let epoch = self.authority()?;
            self.writes().append_sections(epoch, rtdb_history::Entry::single(&removal.edit)?).await?;
        }
        self.retire_staged_payload_keys().await
    }

    pub(super) fn publication_pages(&self) -> Result<PublicationPages> {
        let authority = self.authority()?;
        if !self.flush_read().settled_for_flush(authority)? {
            return Err(rtdb_log::no_writer());
        }
        Ok(PublicationPages {
            reader: Arc::clone(&self.store),
            output: self.flush_read().publications()?.publication(),
            allocator: ObjectAllocator::fresh(),
            database: self.options.database,
            epoch: authority.epoch.0,
            lineage: self.options.units.lineage(),
            next: rtdb_log::segment_log::next(self.state().head)?,
        })
    }
}

impl PublicationPages {
    pub(super) async fn finish(&self) -> Result<()> { Ok(self.output.keys.publish().await?) }

    async fn upload(&self, descriptor: PageDescriptor, bytes: Bytes, protected: Option<&ProtectedUnits>) -> Result<PhysicalObjectName> {
        descriptor.validate()?;
        let address = self.allocator.allocate()?;
        let key = ObjectKey::new(address.to_string())?;
        let records = CollectionRecords::new(&self.reader);
        // The next uncheckpointed position protects the allocation across a lost append acknowledgement or writer change.
        records.claim_log_tail(self.database, self.next.0, std::slice::from_ref(&key)).await?;
        if let Some(units) = protected {
            let seal = self.output.keys.assign(&key).await?.seal;
            records.claim_staged_payload(
                self.database, StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() },
            ).await?;
        }
        self.output.store.put_unit(&UnitName::new(key)?, &rtdb_seal::layout::FIXED, bytes).await?;
        Ok(address)
    }
}

#[async_trait::async_trait]
impl PageReader for PublicationPages {
    async fn get_page(&self, page: &RootRef) -> Result<Bytes> {
        StagingPageReader::new(&self.reader).get_page(page).await
    }
}

#[async_trait::async_trait]
impl AllocatedPageStore for PublicationPages {
    async fn put_allocated(&self, descriptor: PageDescriptor, bytes: Bytes) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, None).await
    }

    async fn put_staged_payload(
        &self, descriptor: PageDescriptor, bytes: Bytes, units: &ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, Some(units)).await
    }
}

/// The writer's allocated-page port as the staging ground it supplies the shard runtime of a database of shards with
/// ([`crate::plane::Plane::publication`], SHARD-v2 R37): the same tail claim and sealed upload as its own staging.
#[async_trait::async_trait]
impl crate::publication::StagingPages for PublicationPages {
    fn store(&self) -> &dyn AllocatedPageStore { self }

    async fn finish(&self) -> Result<()> { Ok(self.output.keys.publish().await?) }

    async fn retire_unheld_payloads(&self, roots: &[StagingRoot]) -> Result<()> {
        retire_unheld_payloads(&self.reader, self.database, self.epoch, self.lineage, roots).await
    }

    async fn staged_payload_retired(&self, page: &RootRef) -> Result<bool> {
        let object = ObjectKey::new(page.object_key())?;
        let header = self.reader.header_of(&object).await?;
        let seal = header.seal;
        if header.length != page.length || seal.lineage != self.lineage {
            return Ok(false);
        }
        let keys = self.reader.keys();
        let ring = keys.fresh(&object, seal).await?;
        if !ring.objects().any(|(ordinal, name)| ordinal == u32::from(seal.object) && name == object.as_str()) {
            return Ok(false);
        }
        let page_count = header.page_count().max(1);
        if keys.lost_pages(&object, seal, page_count).await?.len() != page_count as usize {
            return Ok(false);
        }
        // The freshly witnessed punctures precede settlement, which acknowledges them in the recovery region.
        Ok(matches!(keys.settle(seal.ring()).await?, KeyringRegions::Live | KeyringRegions::Retired))
    }
}

impl WriterCore {
    /// `pages` as the staging ground of one operation of the shard runtime, charged against `limit` (SHARD-v2 R37, R57 §7).
    pub(super) fn ground_of(&self, pages: PublicationPages, limit: u64) -> crate::publication::StagingGround {
        crate::publication::StagingGround { pages: Arc::new(pages), memory: Arc::clone(&self.options.memory), limit }
    }

    /// Allocates staging directory pages for a seated owner's handoff, under Home's current publication authority.
    #[allow(clippy::too_many_arguments)]
    pub fn handoff_staging_ground(
        reader: Arc<UnitStore>, output: Publication, database: Uuid, epoch: u64,
        lineage: rtdb_keys::names::LineageId, next: Lsn,
        memory: Arc<rtdb_budget::memory::MemoryBudget>, limit: u64,
    ) -> crate::publication::StagingGround {
        let pages = PublicationPages { reader, output, allocator: ObjectAllocator::fresh(), database, epoch, lineage, next };
        crate::publication::StagingGround { pages: Arc::new(pages), memory, limit }
    }

    /// A staging ground over this writer's allocated-page port, for one operation of the shard runtime that edits a shard's
    /// staging root (a handoff that carries staged parts with their cells, SHARD-v2 R57 §7): it serves that operation only.
    pub fn staging_ground(&self) -> Result<crate::publication::StagingGround> {
        let pages = self.publication_pages()?;
        Ok(self.ground_of(pages, self.options.staging_stock_bytes))
    }
}

pub(super) enum StagingRootInstall<'a> {
    Stage { units: &'a rtdb_tx::publication::StageUnits, staging_limit: u64, lease_cutoff: Option<Timestamp> },
    Abandon,
}

impl WriterCore {
    /// Refuses reaction edits where the database settles no row deadlines durably (SHARD-v2 R73): the enrollments and custody
    /// slots they edit live in the durable deadline index, as `Plane::write_reaction` requires of an inline Submit.
    pub(super) fn require_reaction_index(&self) -> Result<()> {
        if self.options.row_deadline_store.is_none() {
            return Err(Anomaly::from_code(crate::errors::ROW_DEADLINE_TIMER, "Reaction edits require a durable deadline index"));
        }
        Ok(())
    }

    /// Stage one cell-keyed body against the caller's admitted staging stock.
    pub(in crate::pipeline) async fn stage_publication_part(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<[u8; 32]>, part: rtdb_tx::publication::Part,
        staging_limit: u64,
    ) -> Result<crate::publication::StagedPart> {
        use rtdb_tx::publication::StageLease;

        part.require_reaction_admission(self.head().meta.placed())?;
        self.begin_publication(admission, id).await?;
        self.require_open_publication(id).await?;
        // SHARD-v2 R73, R37, R57 §7: a database of shards stages a part carrying reaction edits at its owner under the admission
        // inline Submit takes at N > 1 (`Plane::write_reaction`); the edits settle at Publish, in the one `Xact` over every custody
        // owner, whose assembled decision judges the publisher's read authority.
        if self.is_sharded() && part.has_reaction_edits() {
            self.require_reaction_index()?;
        }
        // A lease is admitted here, on the keepers' witness, before the part is staged anywhere; a database of shards enforces its
        // cutoff at the owner's own append, judged on home's witnessed grant time (SHARD-v2 R37, R71).
        let part = if let Some(lease) = part.stage_lease() {
            const MAX_LEASE_MICROS: i64 = 30_000_000;
            let until = match lease { StageLease::Requested { until } | StageLease::Admitted { until, .. } => until };
            let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.witness().await?;
            if until <= witnessed.upper() || until.0 > witnessed.lower().0.saturating_add(MAX_LEASE_MICROS) {
                return Err(Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                    "A stage lease must expire after the keeper witness and within thirty seconds"));
            }
            part.with_stage_lease(Some(StageLease::Admitted { until, witnessed_upper: witnessed.upper() }))
        } else {
            part
        };
        let head = self.head();
        let snapshot = head.snapshot();
        let staged_units = part.validate_stage(snapshot, key.cell).map_err(|error| {
            use rtdb_tx::publication::PartError;
            match error {
                PartError::WriterControl => Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, "A staged part cannot carry erasure"),
                PartError::UnitIdTooShort => rtdb_value::unit_digest::unit_id_too_short(),
                PartError::MissingIncarnation => Anomaly::from_code(
                    Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                    "A global expectation needs the database incarnation",
                ),
                _ => Anomaly::from_code(rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "The staged writes are outside their part's cell range"),
            }
        })?;
        self.require_staging_units_open(&staged_units).await?;
        let unchanged_prefix = if part.guards().any(|guard| matches!(guard,
            rtdb_typed::submit::Guard::Absent { .. } | rtdb_typed::submit::Guard::Unchanged { .. })) {
            let (prefix, _) = self.write_view().durable_lookup(TransactState::staged_guard_reads(), |state, reads| {
                state.check_staged_guards(reads, &part)
            }).await?;
            prefix
        } else {
            None
        };
        let pages = self.publication_pages()?;
        // A database of shards stages the part at the owner of its cells, through its shard runtime (SHARD-v2 R37, R57 §7).
        // A protected part attaches its units at their anchors and captures its decision fold set at its owner there (R56 K3, K9);
        // the marks are read after its units were checked open, as at one owner.
        if self.is_sharded() {
            let protected = if staged_units.is_empty() {
                None
            } else {
                let registrations = staged_units.anchored_registrations().collect();
                let anchor_keys = staged_units.anchor_keys().collect();
                let units = staged_units.into_units();
                let lineage = self.erasure_reader.read_mark().ok_or_else(no_writer)?;
                let database_mark = lineage.newest(*self.options.database.as_bytes());
                Some(crate::publication::ProtectedStage { units, registrations, anchor_keys, database_mark, lineage })
            };
            let ground = self.ground_of(pages, staging_limit);
            let op = crate::publication::PublicationOp::Stage { id: id.clone(), key, expected, part, protected };
            return match self.plane().publication(self, ground, op).await? {
                crate::publication::PublicationAnswer::Staged(staged) => Ok(staged),
                _ => Err(misanswered()),
            };
        }
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let meta = &self.state().transactions.head().meta;
        let predecessor = meta.staging_root().clone();
        let lease_cutoff = directory.stage_lease_cutoff(&predecessor, id, &key, &part).await?;
        let mut prepared = if staged_units.is_empty() {
            part.into()
        } else {
            let lineage = self.erasure_reader.read_mark().ok_or_else(no_writer)?;
            let mark = lineage.newest(*self.options.database.as_bytes());
            let closures = self.catalogs.head_codec().stage_closures(meta);
            crate::publication::PreparedStagePart::at_attach_grant(part, closures, mark, lineage)?
        };
        prepared.unchanged_prefix = unchanged_prefix;
        let (staged, edit) = directory.stage(&predecessor, id, key, expected, prepared, staging_limit, meta.witnessed_lo()).await?;
        if let Some(edit) = edit {
            pages.finish().await?;
            self.commit_staging_root(admission, id, edit, StagingRootInstall::Stage { units: &staged_units, staging_limit, lease_cutoff }).await?;
        } else {
            let order = self.begin_publication(admission, id).await?;
            self.require_staging_units_open(&staged_units).await?;
            self.require_open_publication(id).await?;
            if let TransactionOrder::Granted { expiry, .. } = order {
                self.require_grant_unexpired(expiry)?;
            }
            if self.state().transactions.head().meta.staging_root() != &predecessor {
                return Err(Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The staged-publication directory moved"));
            }
        }
        if expected.is_some() {
            self.retire_staged_payload_keys().await?;
        }
        Ok(staged)
    }

    /// Abandon exactly the named publication manifest and answer the bytes released by its acknowledged edit.
    pub(super) async fn abandon_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        self.begin_publication(admission, id).await?;
        let pages = self.publication_pages()?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.witness().await?;
        let meta = &self.state().transactions.head().meta;
        let retention = rtdb_tx::transact::adapter_receipt_retention(self.options.adapter_receipt_retention, meta.readable_window());
        let micros = i64::try_from(retention.as_micros()).unwrap_or(i64::MAX);
        let expires_at = Timestamp(witnessed.upper().0.saturating_add(micros));
        // A database of shards releases the parts at every owner that holds them (SHARD-v2 R37, R57 §7).
        if self.is_sharded() {
            let ground = self.ground_of(pages, 0);
            let op = crate::publication::PublicationOp::Abandon { id: id.clone(), manifest, witnessed_lo: witnessed.lower(), expires_at };
            return match self.plane().publication(self, ground, op).await? {
                crate::publication::PublicationAnswer::Abandoned(released) => Ok(released),
                _ => Err(misanswered()),
            };
        }
        let (released, edit) = directory.abandon(meta.staging_root(), id, manifest, witnessed.lower(), expires_at).await?;
        if let Some(edit) = edit {
            pages.finish().await?;
            self.commit_staging_root(admission, id, edit, StagingRootInstall::Abandon).await?;
        }
        self.retire_staged_payload_keys().await?;
        Ok(released)
    }

    pub(super) async fn require_staging_units_open(&mut self, units: &rtdb_tx::publication::StageUnits) -> Result<()> {
        if units.is_empty() { return Ok(()); }
        self.erasure_work().refresh_ledgers_now().await?;
        let reads = self.durable_transactions().staging_unit_reads(units);
        self.write_view().durable_lookup(reads, |state, reads| state.require_staging_units_open(reads, units)).await?;
        Ok(())
    }

    async fn require_open_publication(&self, id: &rtdb_tx::publication::PublicationId) -> Result<()> {
        let key = rtdb_tx::publication::receipt_key(&id.principal, &id.key);
        let read = TransactState::receipt_read_key(&key, None);
        self.write_view().durable_lookup(BTreeSet::from([read]), |state, reads| {
            state.require_open_publication(reads, &key)
        }).await?;
        Ok(())
    }

    /// Orders all parts as one typed decision and releases their stock only with the applied receipt.
    pub(super) async fn publish_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed::submit::HistoryWindow>,
        visibility: DecisionVisibility,
    ) -> Result<Receipt> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, Default::default(), false, None, Default::default()).await
    }

    /// [`Self::publish_publication`] under the caller's reservation `turn` (SHARD-v2 R40): the assembled decision, at the single
    /// log or at the owner or coordinator of a database of shards, is ordered by the database's one book like a submission, and
    /// settles the turn with its receipt. A settled receipt answers a retry before fresh turn admission.
    pub(in crate::pipeline) async fn publish_publication_ordered(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed::submit::HistoryWindow>,
        visibility: DecisionVisibility, turn: rtdb_typed::reservation::Turn,
        require_turn_support: bool, custody_edep: Option<u64>,
        adoption: rtdb_typed::erase::binding::AdoptionEvidence,
    ) -> Result<Receipt> {
        use rtdb_tx::publication::{publish_intent, receipt_key};

        self.refresh_publication(admission, id).await.map_err(Anomaly::with_prior_use_unknown)?;
        self.require_locally_clear().map_err(Anomaly::with_prior_use_unknown)?;
        if !self.is_sharded() && !matches!(self.role(), crate::pipeline::Role::Writer(_)) {
            return Err(no_writer().with_prior_use_unknown());
        }
        let key = receipt_key(&id.principal, &id.key);
        let intent = rtdb_tx::adapter::bind_custody_edep_fingerprint(
            visibility.bind_submit_fingerprint(publish_intent(manifest, tail, within)), custody_edep,
        );
        let read = TransactState::receipt_read_key(&key, None);
        let (retry, _) = self.write_view().durable_lookup(BTreeSet::from([read]), |state, reads| {
            state.retry_publication(reads, &key, intent)
        }).await.map_err(Anomaly::with_prior_use_unknown)?;
        if let Some(receipt) = retry {
            self.require_admitted(RequestKind::Write).map_err(Anomaly::with_prior_use_unknown)?;
            // A database of shards answers a retry of a Publish that erased by unit once the masking mark passed its scoped
            // erase, as it answered the first time (SHARD-v2 §5.1 K8).
            if self.is_sharded() && receipt.erasure.is_some() {
                return self.plane().ledger_erase(self, receipt).await.map_err(Anomaly::with_prior_use_unknown);
            }
            self.erasure_work().finish_owed_erasure().await.map_err(Anomaly::with_prior_use_unknown)?;
            self.retire_staged_payload_keys().await.map_err(Anomaly::with_prior_use_unknown)?;
            return Ok(receipt);
        }
        let order = self.require_publication_order(admission).await.map_err(Anomaly::with_prior_use_unknown)?;
        if require_turn_support {
            self.require_dedicated_turn().map_err(Anomaly::with_prior_use_unknown)?;
        }
        self.require_keyed_turn(&turn).map_err(Anomaly::with_prior_use_unknown)?;
        let pages = self.publication_pages()?;
        // A database of shards publishes the parts every owner holds as one `Xact` decision, home's receipt, settled at each
        // owner in its share (SHARD-v2 R37, R57 §7).
        if self.is_sharded() {
            if tail.is_some_and(rtdb_tx::publication::Part::has_reaction_edits) {
                self.require_reaction_index()?;
            }
            if let Some(tail) = tail {
                tail.require_reaction_admission(self.head().meta.placed())?;
            }
            let ground = self.ground_of(pages, self.options.staging_stock_bytes);
            let expiry = match order {
                TransactionOrder::Granted { expiry, .. } => Some(expiry),
                _ => None,
            };
            let op = crate::publication::PublicationOp::Publish {
                id: id.clone(), manifest, tail: tail.cloned(), within, visibility, expiry, turn, custody_edep, adoption,
            };
            // A Publish whose terminal part erased by unit committed one scoped erase `Xact`: it is acknowledged only once its ledger
            // entry is written and the masking mark passed it, in version order (SHARD-v2 §5.1 K7, K8).
            return match self.plane().publication(self, ground, op).await.map_err(publish_order_failure)? {
                crate::publication::PublicationAnswer::Published(receipt) if receipt.erasure.is_some() => {
                    self.plane().ledger_erase(self, receipt).await.map_err(Anomaly::with_prior_use_unknown)
                }
                crate::publication::PublicationAnswer::Published(receipt) => Ok(receipt),
                _ => Err(misanswered()),
            };
        }
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let current = self.state().transactions.head();
        let holds = rtdb_unit_store::held_answers::HeldAnswers::new(Arc::clone(self.buffers.object_store()), self.options.database);
        let request = directory.prepare_publish(current.meta.staging_root(), id, manifest, tail, within, visibility, current.snapshot()).await?
            .with_custody_edep(custody_edep)?
            .with_binding_adoption(adoption)
            .open_adapter_witnesses(self.options.database, self.tokens.as_ref(), &holds).await
            .with_turn(turn);
        pages.finish().await?;
        let resolved = self.apply_serial_transaction(&request, order, None).await.map_err(publish_order_failure)?;
        if matches!(&resolved.receipt.adapter, Some(rtdb_typed::submit::Evidence::Unrecorded(refusal))
            if matches!(refusal.site_and_cause().1, rtdb_typed::submit::Refusal::DescendantBindingUnread { .. }
                | rtdb_typed::submit::Refusal::BindingProbeRetired | rtdb_typed::submit::Refusal::BindingProposalExpired { .. }))
        {
            return Ok(resolved.receipt);
        }
        self.retire_staged_payload_keys().await.map_err(Anomaly::with_prior_use_unknown)?;
        Ok(resolved.receipt)
    }

    pub(super) async fn begin_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
    ) -> Result<TransactionOrder<'static>> {
        self.refresh_publication(admission, id).await?;
        self.require_publication_order(admission).await
    }

    async fn refresh_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
    ) -> Result<()> {
        self.refresh_for_write().await?;
        // A database of shards stages and publishes through its running shard runtime (SHARD-v2 R37); one configured for shards
        // whose runtime has not started has no owner to stage at yet.
        if !self.is_sharded() && self.options.shards.get() != 1 {
            return Err(Anomaly::from_code(crate::errors::SHARD_UNSUPPORTED, "A sharded publication requires its running shard runtime"));
        }
        if !(16..=64).contains(&id.key.len()) {
            return Err(Anomaly::from_code(rtdb_tx::errors::INVALID_IDEMPOTENCY_KEY, "A publication key must contain 16 to 64 bytes"));
        }
        if id.database != admission.writer.db_log || id.database != rtdb_value::coord::LogId::of(self.head().cut().basis.database) {
            return Err(Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The publication belongs to another database"));
        }
        Ok(())
    }

    async fn require_publication_order(&self, admission: PublicationAdmission) -> Result<TransactionOrder<'static>> {
        self.require_admitted(RequestKind::Write)?;
        let epoch = admission.writer.epoch;
        match admission.grant {
            Some(rtdb_typed::submit::SubmitGrant { expiry, erases }) => {
                self.require_scope_admitting(epoch, None, RequestKind::Write).await?;
                self.require_grant_unexpired(expiry)?;
                Ok(TransactionOrder::Granted { epoch, expiry, erases })
            }
            None => {
                self.write_view().require_adapter_epoch(admission.writer.epoch)?;
                Ok(TransactionOrder::Bound { epoch })
            }
        }
    }

    /// Commits the directory built by one Stage or Abandon over the current staging stock.
    /// The caller stores the immutable directory before requesting this installation.
    pub(super) async fn commit_staging_root(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        edit: rtdb_fold_persisted::history::StagingRootEdit, install: StagingRootInstall<'_>,
    ) -> Result<()> {
        let order = self.begin_publication(admission, id).await?;
        let (staging_limit, lease_cutoff) = match install {
            StagingRootInstall::Stage { units, staging_limit, lease_cutoff } => {
                self.require_staging_units_open(units).await?;
                self.require_open_publication(id).await?;
                if let TransactionOrder::Granted { expiry: expires_at, .. } = order {
                    self.require_grant_unexpired(expires_at)?;
                }
                (staging_limit, lease_cutoff)
            }
            StagingRootInstall::Abandon => (0, None),
        };
        let epoch = self.authority()?;
        let current = self.state().transactions.head().meta.staging_root();
        if current == &edit.next { return Ok(()); }
        if current != &edit.predecessor {
            return Err(Anomaly::from_code(crate::errors::STAGING_ROOT_MOVED, "The staged-publication directory moved"));
        }
        let charged = current.charged_bytes();
        if edit.next.charged_bytes().saturating_sub(charged) > staging_limit.saturating_sub(charged) {
            return Err(Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes"));
        }
        let sections = rtdb_history::Entry::single(&edit)?;
        if let Some(cutoff) = lease_cutoff {
            let witnessed = self.write_state.writer.as_ref().ok_or_else(no_writer)?.keeper_time.witness().await?;
            if witnessed.upper() >= cutoff {
                return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::PublicationMoved).code(),
                    "The stage owner's append no longer admits the lease"));
            }
        }
        self.writes().append_sections(epoch, sections).await
    }
}

// Ordering can recheck scope, expiry and the turn after opening the staged parts.
fn publish_order_failure(error: Anomaly) -> Anomaly {
    if matches!(error.kind,
        Kind::Conflict(ConflictKind::Fenced | ConflictKind::WriterEpochStale | ConflictKind::Suspended | ConflictKind::CutUndone)
        | Kind::Route(_))
        || error.code == crate::errors::WORKLOAD_GRANT
        || error.code == rtdb_tx::errors::RESERVATION_EXPIRED
        || error.code == rtdb_tx::errors::RESERVATION_INVALID
    {
        error.with_prior_use_unknown()
    } else {
        error
    }
}
