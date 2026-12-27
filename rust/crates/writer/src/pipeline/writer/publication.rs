use rtdb_value::error::public;
use std::{collections::BTreeSet, convert::Infallible, sync::{Arc, Mutex, PoisonError}};

use bytes::Bytes;
use logkeeper_contract::Lsn;
use rtdb_blob::key::ObjectKey;
use rtdb_cow_tree::{AllocatedPageStore, PageReader, StagedPageStore, cow_page::{PageDescriptor, RootRef}};
use rtdb_fold_persisted::history::{StagingDisposition, StagingPageReader, StagingRelease, StagingRoot, StagingRootEdit};
use rtdb_unit_store::{allocation::ObjectAllocator, unit_name::UnitName, unit_store::UnitStore};
use rtdb_reclaim_ledger::{collection::CollectionRecords, collection::StagedPayloadKey};
use rtdb_domain::admission::WriteAdmission;
use rtdb_effects::plan::{Outcome, drive, lent};
use {rtdb_domain::admission::client_tag::ClientAdmissionTag, rtdb_value::{error::{IncorrectKind, PublicationMoveCause, Result}, object::PhysicalObjectName, key_id::ProtectedUnits}};
use uuid::Uuid;

use crate::publication::{Directory, ReleaseSlot, permits, release_refusal};

use super::super::{flush::Publication, receipt_evidence::{ReceiptsNow, Recorded}};
use super::abandon_run;
use super::publication_flow_step;
use super::publication_step::{KeyAnswer, Lapse, Released, closed_for, is_over, key_answer, lapse, lets_payload_go, may_lease, within_longest};
use super::publication_told::{after_order, after_release_lookup, failed};
use super::publish_run::{self, Ask, Decided, Refusal, Told};
use super::{Anomaly, ConflictKind, DecisionScope, GuardedWrite, Kind, PublicationAdmission, Receipt, RequestKind, Timestamp, TransactState, TransactionOrder, WriterCore, no_writer};

/// Passive page allocation during one ordered edit of the staging root.
pub(super) struct PublicationPages {
    reader: Arc<UnitStore>,
    output: Publication,
    allocator: ObjectAllocator,
    database: Uuid,
    epoch: u64,
    next: Lsn,
    /// The protected payloads whose custody is recorded and whose bytes wait for [`Self::finish`].
    payloads: Mutex<Vec<(UnitName, Bytes)>>,
}

/// Retire only allocations absent from the installed Home staging root and claimed through this epoch.
/// The custody owner brackets each settled payload with witnessed lease writes before removing it.
pub(super) async fn retire_unheld_payloads(
    store: &Arc<UnitStore>, database: Uuid, epoch: u64, lineage: rtdb_keys::names::LineageId, root: &StagingRoot,
    time: &rtdb_log::KeeperTime,
) -> Result<()> {
    let records = CollectionRecords::new(store);
    let mut walk = rtdb_blob::ListingWalk::begin();
    let mut held: Option<BTreeSet<PhysicalObjectName>> = None;
    while let Some(page) = records.staged_payload_page(database, &mut walk).await? {
        if publication_flow_step::payload_page_needs_root_load(held.is_some(), page.is_empty()) {
            let reader = StagingPageReader::new(store);
            held = Some(root.protected_payloads(&reader).await?);
        }
        for payload in page {
            if !lets_payload_go(payload.epoch, epoch, held.as_ref().is_none_or(|held| held.contains(&payload.address))) {
                continue;
            }
            if payload.seal.lineage != lineage {
                return Err(rtdb_value::error::Anomaly::from_code(
                    rtdb_reclaim_ledger::errors::COLLECTION_KEY, "The staged payload key belongs to another lineage"));
            }
            records.retire_staged_payload(database, payload, time).await?;
        }
    }
    Ok(())
}

impl WriterCore {
    /// The caller holds the single-log order point after settling all ambiguous appends.
    /// Compare custody with the installed root so a prepared edit, lost reply or older checkpoint cannot retire a live part.
    pub(in crate::pipeline) async fn retire_staged_payload_keys(&self) -> Result<()> {
        let authority = self.flush_read().settled_authority()?.ok_or_else(no_writer)?;
        let _ = self.flush_read().policy_head(authority).await?;
        let time = self.keeper_time_source().ok_or_else(no_writer)?;
        let root = self.require_prefix()?.transactions.head().meta.staging_root().clone();
        retire_unheld_payloads(&self.store, self.options.database, authority.epoch.0, self.options.units.lineage(), &root, &time).await
    }

    /// [`Self::retire_staged_payload_keys`] for a writerless recovery whose state is exactly the sealed end below the
    /// tenure `hot`: the payloads an earlier writer claimed that the sealed root does not hold. `hot`'s own writer
    /// retires the same set before it serves, and a payload it claims itself is left alone.
    pub(in crate::pipeline) async fn retire_staged_payload_keys_below(
        &self, hot: super::super::AppendAuthority, time: &rtdb_log::KeeperTime,
    ) -> Result<()> {
        let Some(fenced) = publication_flow_step::fenced_epoch_below(hot.epoch.0) else { return Ok(()) };
        let root = self.require_prefix()?.transactions.head().meta.staging_root().clone();
        retire_unheld_payloads(&self.store, self.options.database, fenced, self.options.units.lineage(), &root, time).await
    }

    pub(super) async fn publication_pages(&self) -> Result<PublicationPages> {
        let authority = self.flush_read().settled_authority()?.ok_or_else(no_writer)?;
        self.publication_pages_under(authority, rtdb_log::segment_log::next(self.require_prefix()?.head)?).await
    }

    /// The log-tail claim of each upload holds it until a root covers `next`. This writer cuts none before the edit that
    /// names the pages is appended, so its own claim protects nothing more and only has to end.
    async fn publication_pages_under(&self, authority: super::super::AppendAuthority, next: Lsn) -> Result<PublicationPages> {
        let expires = self.flush_read().upload_lease_expires().await?;
        Ok(PublicationPages {
            reader: Arc::clone(&self.store),
            output: self.flush_read().publications_at_head(authority, expires)?.publication(),
            allocator: self.store.object_allocator()?,
            database: self.options.database,
            epoch: authority.epoch.0,
            next,
            payloads: Mutex::default(),
        })
    }

    pub(super) async fn settle_erased_staging(
        &mut self, authority: super::super::AppendAuthority, write: &mut super::Append,
    ) -> Result<()> {
        let writer = self.seat.phase.writer().ok_or_else(no_writer)?;
        let Some(tx) = writer.pipeline.staged_erasure(write.version.0) else { return Ok(()); };
        let units: BTreeSet<_> = rtdb_tx::record_effect::closed_by(tx.effects()).into_iter().collect();
        if publication_flow_step::erased_units_empty(units.len()) {
            return Ok(());
        }
        let predecessor = self.durable_transactions()?.head().meta.staging_root();
        let root = tx.staging_settlement().map_or(predecessor, |edit| &edit.next);
        let pages = self.publication_pages_under(authority, write.at).await?;
        let directory = Directory::new(&pages, &self.options.memory);
        let Some(edit) = directory.settle_erased_units(predecessor, root, &units, write.version.0, tx.census_moment()).await? else {
            return Ok(());
        };
        pages.finish().await?;
        let writer = self.seat.phase.writer_mut().ok_or_else(no_writer)?;
        let decision = write.decision.take().ok_or_else(|| super::order_error("A staging release needs its recorded decision"))?;
        write.decision = Some(writer.pipeline.settle_erased_staging(write.version.0, decision, edit)?);
        Ok(())
    }

    pub(in crate::pipeline) async fn prepare_restore_staging_release(
        &self, authority: super::super::AppendAuthority, at: Lsn, marker: u64, cap: u64, decided_at: Timestamp,
    ) -> Result<Option<StagingRootEdit>> {
        let pages = self.publication_pages_under(authority, at).await?;
        let root = self.durable_transactions()?.head().meta.staging_root();
        let edit = Directory::new(&pages, &self.options.memory).settle_restore(root, marker, cap, decided_at).await?;
        if publication_flow_step::restore_edit_needs_finish(edit.is_some()) {
            pages.finish().await?;
        }
        Ok(edit)
    }
}

impl PublicationPages {
    /// Uploads the protected payloads, then names every page of this edit in its keyring.
    pub(super) async fn finish(&self) -> Result<()> {
        let payloads = std::mem::take(&mut *self.payloads.lock().unwrap_or_else(PoisonError::into_inner));
        for (name, bytes) in payloads {
            self.output.store.put_unit(&name, &rtdb_value::page_layout::FIXED, bytes).await?;
        }
        Ok(self.output.keys.publish().await?)
    }

    fn holds_payloads(&self) -> bool {
        publication_flow_step::publication_holds_payloads(self.payloads.lock().unwrap_or_else(PoisonError::into_inner).len())
    }

    async fn upload(&self, descriptor: PageDescriptor, bytes: Bytes, protected: Option<&ProtectedUnits>) -> Result<PhysicalObjectName> {
        descriptor.validate()?;
        let address = self.allocator.allocate()?;
        let key = ObjectKey::new(address.to_string())?;
        let records = CollectionRecords::new(&self.reader);
        // The next uncheckpointed position protects the allocation across a lost append acknowledgement or writer change.
        records.claim_log_tail(self.database, self.next, std::slice::from_ref(&key)).await?;
        if let Some(units) = protected {
            let seal = self.output.keys.assign(&key).await?.seal;
            records.claim_staged_payload(
                self.database, StagedPayloadKey { address, epoch: self.epoch, seal, units: units.clone() },
            ).await?;
            self.payloads.lock().unwrap_or_else(PoisonError::into_inner).push((UnitName::new(key)?, bytes));
            return Ok(address);
        }
        self.output.store.put_unit(&UnitName::new(key)?, &rtdb_value::page_layout::FIXED, bytes).await?;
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
}

#[async_trait::async_trait]
impl StagedPageStore for PublicationPages {
    async fn put_staged_payload(
        &self, descriptor: PageDescriptor, bytes: Bytes, units: &ProtectedUnits,
    ) -> Result<PhysicalObjectName> {
        self.upload(descriptor, bytes, Some(units)).await
    }
}

/// Passive: what every step of one Publish reads.
struct PublishCall<'a> {
    admission: PublicationAdmission,
    id: &'a rtdb_tx::publication::PublicationId,
    manifest: [u8; 32],
    tail: Option<&'a rtdb_tx::publication::Part>,
    within: Option<rtdb_typed_model::submit::HistoryWindow>,
    require_turn_support: bool,
    custody_edep: Option<u64>,
    client_admission_tag: Option<ClientAdmissionTag>,
}

/// Passive: what goes into the decision of one Publish.
struct PublishTerms {
    visibility: DecisionScope,
    turn: rtdb_typed_model::reservation::Turn,
    write_admission: Option<WriteAdmission>,
    generation_lease: Option<rtdb_typed_model::generation_floor::GenerationLease>,
    adoption: rtdb_typed_model::erase::binding::AdoptionEvidence,
    looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
}

pub(super) enum StagingRootInstall<'a> {
    Stage {
        units: &'a rtdb_tx::publication::StageUnits,
        staging_limit: u64,
        manifest: [u8; 32],
        lease_until: Timestamp,
        lease_cutoff: Timestamp,
    },
    Abandon,
}

impl WriterCore {
    /// Stage one cell-keyed body against the caller's admitted staging stock. A Stage is refused for want of room only when no
    /// part whose lease is over holds any: a publisher that ended before its Publish must not keep its room for good. A Stage
    /// whose own publication lapsed gets no room from it: the discard closes the key, and the second try is refused with it.
    pub(in crate::pipeline) async fn stage_stored_part(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<[u8; 32]>, body: rtdb_tx::publication::StoredPartBody,
        staging_limit: u64, visibility: &DecisionScope,
    ) -> Result<crate::publication::StagedPart> {
        let staged = self.stage_within_room(admission, id, key.clone(), expected, body.clone(), staging_limit, visibility).await;
        match staged {
            Err(full) if full.code.is_one_of(&[crate::errors::STAGING_EXHAUSTED]) => {
                if !self.discard_lapsed_parts().await { return Err(full); }
                self.stage_within_room(admission, id, key, expected, body, staging_limit, visibility).await
            }
            decided => decided,
        }
    }

    /// Takes the publications out that have a part whose lease is over, and answers whether it gave room back. A failure leaves them for the
    /// next flush or the next Stage that finds no room, and does not fail its caller, which did nothing yet.
    pub(in crate::pipeline) async fn discard_lapsed_parts(&mut self) -> bool {
        match self.discard_over_parts().await {
            Ok(released) => publication_flow_step::discard_released_any(released),
            Err(error) => {
                tracing::warn!(database = %self.options.database, code = %error.code,
                    "The staged parts whose lease is over were not discarded; the next flush tries again");
                false
            }
        }
    }

    /// The time of the record is no earlier than the keepers' latest bound, so the log holds the lapse of each part that it
    /// takes out, and no later Publish finds one of them live. A suspended writer leaves them, like the turns that lapsed.
    async fn discard_over_parts(&mut self) -> Result<u64> {
        let has_dir = self.durable_transactions()?.head().meta.staging_root().directory().is_some();
        if publication_flow_step::discard_over_skipped(self.leaves_lapses(), has_dir) { return Ok(0); }
        let Some(epoch) = self.flush_read().settled_authority()? else { return Ok(0) };
        let witnessed = self.seat.phase.writer().ok_or_else(no_writer)?.keeper_time.witness().await?;
        let at = self.publication_decision_time(witnessed.upper())?;
        let pages = self.publication_pages().await?;
        let root = self.require_prefix()?.transactions.head().meta.staging_root().clone();
        let directory = Directory::new(&pages, &self.options.memory);
        let position = self.require_prefix()?.stream.version(pages.next)?.0;
        let over = directory.discard_lapsed(&root, position, at, |until| is_over(until.map(|until| until.0), witnessed.lower().0)).await?;
        let Some((released, edit)) = over else { return Ok(0) };
        pages.finish().await?;
        let edit = edit.at_stage_decision(at, None)?;
        self.writes().append_sections(epoch, rtdb_history::Entry::single(&edit)?).await?;
        if let Err(error) = self.retire_staged_payload_keys().await {
            tracing::warn!(database = %self.options.database, code = %error.code,
                "The payload keys of discarded parts stay in custody until a later retirement");
        }
        Ok(released)
    }

    async fn admit_stage_lease(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, body: rtdb_tx::publication::StoredPartBody,
    ) -> Result<(rtdb_tx::publication::StoredPartBody, Timestamp)> {
        use rtdb_tx::publication::StageLease;

        // A part that nobody renews must end by itself, so no part is held without an end.
        let Some(StageLease::Requested { until } | StageLease::Admitted { until, .. }) = body.stage_lease() else {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "A staged part must have a lease"));
        };
        body.part().require_interest_admission()?;
        self.begin_publication(admission, id).await?;
        self.require_open_publication(id).await?;
        let witnessed = self.seat.phase.writer().ok_or_else(no_writer)?.keeper_time.witness().await?;
        if !may_lease(rtdb_domain::lapse::before(until, witnessed.witnessed_upper()), until.0, witnessed.lower().0) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A stage lease must expire after the keeper witness and within thirty seconds"));
        }
        let body = body.with_stage_lease(StageLease::Admitted { until, witnessed_upper: witnessed.upper() });
        Ok((body, until))
    }

    fn stage_refusal(error: rtdb_tx::publication::PartError) -> Anomaly {
        use rtdb_tx::publication::PartError;
        match error {
            PartError::WriterControl => Anomaly::from_code(rtdb_fold_persisted::errors::INVALID_SECTION, "A staged part cannot carry erasure"),
            PartError::UnitIdTooShort => rtdb_value::key_id::unit_id_too_short(),
            PartError::MissingIncarnation => Anomaly::from_code(
                Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(),
                "A global expectation needs the database incarnation",
            ),
            PartError::InvalidEncoding | PartError::CellMismatch => Anomaly::from_code(
                rtdb_fold_persisted::errors::PLACEMENT_LOCALITY, "The staged writes are outside their part's cell range",
            ),
        }
    }

    async fn stage_guard_prefix(
        &self, part: &rtdb_tx::publication::Part,
    ) -> Result<Option<rtdb_fold_persisted::history::StagedUnchangedPrefix>> {
        if !part.guards().any(|guard| guard.predicate().is_some()) {
            return Ok(None);
        }
        let (prefix, _) = self.write_view().durable_lookup(TransactState::staged_guard_reads(), |state, reads| {
            state.check_staged_guards(reads, part)
        }).await?;
        Ok(prefix)
    }

    fn prepare_stage_body(
        &self, body: rtdb_tx::publication::StoredPartBody, units: &rtdb_tx::publication::StageUnits,
    ) -> Result<crate::publication::PreparedStagePart> {
        // Whoever knows the salt can test guesses of an erased body, so it is drawn at random and never derived from it.
        let mut salt = [0; 32];
        self.buffers.object_store().keys().entropy().fill_bytes(&mut salt).map_err(|_| rtdb_value::errors::entropy_failed())?;
        if !publication_flow_step::attach_stage_lineage(units.is_empty()) {
            Ok(crate::publication::PreparedStagePart::new(body, salt))
        } else {
            let lineage = self.erasure_reader.reading().ok_or_else(no_writer)?.mark().clone();
            let mark = lineage.newest(*self.options.database.as_bytes());
            let closures = std::iter::empty();
            crate::publication::PreparedStagePart::at_attach_grant(body, salt, closures, mark, lineage)
        }
    }

    async fn stage_within_room(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<[u8; 32]>, body: rtdb_tx::publication::StoredPartBody,
        staging_limit: u64, visibility: &DecisionScope,
    ) -> Result<crate::publication::StagedPart> {
        let (body, until) = self.admit_stage_lease(admission, id, body).await?;
        let part = body.part();
        let head = self.applied_head()?;
        let snapshot = head.snapshot();
        let staged_units = part.validate_stage(snapshot, key.cell).map(|units| units.asking(body.looked_up())).map_err(Self::stage_refusal)?;
        self.require_stage_rights(part, &staged_units, visibility).await?;
        self.require_staging_units_open(&staged_units).await?;
        self.require_open_key(id, None).await?;
        let unchanged_prefix = self.stage_guard_prefix(part).await?;
        let pages = self.publication_pages().await?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let meta = &self.require_prefix()?.transactions.head().meta;
        let predecessor = meta.staging_root().clone();
        let lease_cutoff = directory.stage_lease_cutoff(&predecessor, id, &key, until).await?;
        let mut prepared = self.prepare_stage_body(body, &staged_units)?;
        prepared.unchanged_prefix = unchanged_prefix;
        let (staged, edit) = directory.stage(&predecessor, id, key, expected, prepared, staging_limit).await?;
        let edit = edit.unwrap_or_else(|| StagingRootEdit::new(predecessor.clone(), predecessor));
        let install = StagingRootInstall::Stage { units: &staged_units, staging_limit, manifest: staged.manifest, lease_until: until, lease_cutoff };
        self.install_stage(admission, id, &pages, &staged_units, edit, install).await?;
        if expected.is_some() {
            // The Stage is applied.
            self.retire_staged_payload_keys().await.map_err(Anomaly::with_prior_use_unknown)?;
        }
        Ok(staged)
    }

    /// The end of the longest lease that a Stage may ask for now.
    #[cfg(test)]
    pub(in crate::pipeline) async fn longest_lease(&self) -> Timestamp {
        let witnessed = self.seat.phase.writer().unwrap().keeper_time.witness().await.unwrap();
        Timestamp(witnessed.lower().0 + super::publication_step::LONGEST_LEASE)
    }

    /// Stages `part`, under the longest lease if it asks for none.
    #[cfg(test)]
    pub(in crate::pipeline) async fn stage_publication_part(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        key: rtdb_tx::publication::PartKey, expected: Option<[u8; 32]>, part: rtdb_tx::publication::Part, staging_limit: u64,
    ) -> Result<crate::publication::StagedPart> {
        let part = if part.stage_lease().is_some() { part } else {
            let until = self.longest_lease().await;
            part.with_stage_lease(Some(rtdb_tx::publication::StageLease::Requested { until }))
        };
        self.stage_stored_part(admission, id, key, expected, crate::publication::stored_body(part)?, staging_limit,
            &DecisionScope::unrestricted()).await
    }

    /// Uploads a prepared Stage and installs its root.
    /// An erase job reads payload custody only after its erase's mark is published. The custody of these payloads is
    /// already recorded, so either that job sees it, or the mark is visible to the read below and no byte is uploaded.
    pub(super) async fn install_stage(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, pages: &PublicationPages,
        units: &rtdb_tx::publication::StageUnits, edit: StagingRootEdit, install: StagingRootInstall<'_>,
    ) -> Result<()> {
        let installed = async {
            if pages.holds_payloads() {
                self.require_staging_units_open(units).await?;
            }
            pages.finish().await?;
            self.commit_staging_root(admission, id, edit, install).await
        }.await;
        // A closed unit refuses before the append, so the installed root is known not to hold these payloads.
        let is_erased = installed.as_ref().is_err_and(|error| error.erased_unit().is_some());
        if publication_flow_step::install_stage_retire_on_erased(is_erased)
            && let Err(error) = self.retire_staged_payload_keys().await
        {
            tracing::warn!(database = %self.options.database, code = %error.code,
                "A refused Stage's payload keys stay in custody until a later retirement");
        }
        installed
    }

    /// Abandon exactly the named publication manifest and answer the bytes released by its acknowledged edit.
    pub(super) async fn abandon_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        use abandon_run::{Ask, Told};
        let Ok((end, _)) = drive(lent(abandon_run::begin(), self), |(ask, db)| async move {
            let told = match ask {
                Ask::Prior => db.prior_abandon(admission, id, manifest).await.map(Told::Prior),
                Ask::Unused => db.require_unused_publication(id).await.map(|()| Told::Done),
                Ask::Release => Ok(Told::Released(heard(db.release_parts(admission, id, manifest).await))),
                Ask::Retire => db.retire_staged_payload_keys().await.map(|()| Told::Done),
            };
            Ok::<_, Infallible>((told.unwrap_or_else(Told::Failed), db))
        }).await;
        end.map_err(Self::abandon_refused)
    }

    /// What the caller of an Abandon hears of one that did not end well.
    fn abandon_refused(refusal: abandon_run::Refusal<Anomaly>) -> Anomaly {
        use abandon_run::Refusal;
        match refusal {
            Refusal::Failed(error) | Refusal::Open(error) => error,
            Refusal::Foreign => {
                let kind = public::KEY_CONFLICT;
                Anomaly::from_code(kind.code(), "The Abandon key names a different manifest")
            }
            Refusal::Unsettled(error) => error.with_prior_use_unknown(),
            Refusal::Stray => super::order_error("A step of the Abandon answered another one").with_prior_use_unknown(),
        }
    }

    async fn prior_abandon(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32],
    ) -> Result<Option<abandon_run::Prior>> {
        self.begin_publication(admission, id).await?;
        let prior = self.publication_release(id, ReleaseSlot::Abandon).await?;
        Ok(prior.map(|prior| abandon_run::Prior { same: prior.manifest == manifest, bytes: prior.released_bytes.get() }))
    }

    async fn require_unused_publication(&self, id: &rtdb_tx::publication::PublicationId) -> Result<()> {
        let key = id.receipt_key();
        self.write_view().durable_lookup(BTreeSet::new(), |state, reads| {
            state.require_unconsumed_publication(reads, &key)
        }).await?;
        self.publication_release(id, ReleaseSlot::Discard).await?.map_or(Ok(()), |prior| Err(release_refusal(prior)))
    }

    /// The release in `slot` that stands for the key in the durable head.
    async fn publication_release(
        &self, id: &rtdb_tx::publication::PublicationId, slot: ReleaseSlot,
    ) -> Result<Option<StagingRelease>> {
        let pages = self.publication_pages().await?;
        let directory = Directory::new(&pages, &self.options.memory);
        directory.release_for(&self.durable_transactions()?.head().meta, id, slot, self.publication_release_retention()?).await
    }

    async fn release_parts(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32],
    ) -> Result<u64> {
        let pages = self.publication_pages().await?;
        let directory = Directory::new(&pages, &self.options.memory);
        let meta = &self.require_prefix()?.transactions.head().meta;
        let witnessed = self.seat.phase.writer().ok_or_else(no_writer)?.keeper_time.witness().await?;
        let at = self.publication_decision_time(witnessed.upper())?;
        let position = self.require_prefix()?.stream.version(pages.next)?.0;
        let (released, edit) = directory.abandon(meta.staging_root(), id, manifest, position, at).await?;
        pages.finish().await?;
        self.commit_staging_root(admission, id, edit.at_stage_decision(at, None)?, StagingRootInstall::Abandon).await?;
        Ok(released)
    }

    /// How long the release of a publication is kept and answers for its key, counted from the closing ([`closed_for`]).
    fn publication_release_retention(&self) -> Result<std::time::Duration> {
        let receipts = rtdb_tx::transact::adapter_receipt_retention(
            self.options.adapter_receipt_retention, self.durable_transactions()?.head().meta.readable_window(),
        );
        Ok(std::time::Duration::from_micros(closed_for(u64::try_from(receipts.as_micros()).unwrap_or(u64::MAX))))
    }

    pub(in crate::pipeline) async fn retire_staging_releases(&mut self, epoch: super::super::AppendAuthority) -> Result<()> {
        const BATCH: usize = 128;

        let meta = &self.durable_transactions()?.head().meta;
        let has_ledger = meta.staging_root().release_ledger().is_some();
        let settled = self.flush_read().settled_for_flush(epoch)?;
        if publication_flow_step::retire_releases_skipped(self.leaves_lapses(), has_ledger, settled) {
            return Ok(());
        }
        let log = &self.db_log.seat().ok_or_else(no_writer)?.log;
        let floor = super::super::flush::history_floor_in_force(log).await?;
        let pages = self.publication_pages().await?;
        let directory = Directory::new(&pages, &self.options.memory);
        let Some(edit) = directory.retire_releases_before(meta, floor, self.publication_release_retention()?, BATCH).await? else {
            return Ok(());
        };
        pages.finish().await?;
        self.writes().append_sections(epoch, rtdb_history::Entry::single(&edit)?).await
    }

    async fn require_unreleased_publication(&self, id: &rtdb_tx::publication::PublicationId, manifest: [u8; 32]) -> Result<()> {
        self.require_open_key(id, Some(manifest)).await
    }

    /// Refuses a key whose parts were released, by the name of the release. `manifest` is the one that the caller asks for.
    async fn require_open_key(&self, id: &rtdb_tx::publication::PublicationId, manifest: Option<[u8; 32]>) -> Result<()> {
        let pages = self.publication_pages().await?;
        let directory = Directory::new(&pages, &self.options.memory);
        let meta = &self.durable_transactions()?.head().meta;
        let retention = self.publication_release_retention()?;
        for slot in [ReleaseSlot::Abandon, ReleaseSlot::Discard] {
            let prior = directory.release_for(meta, id, slot, retention).await?;
            let released = prior.map(|prior| Released {
                by_caller: prior.disposition == StagingDisposition::Abandoned, same: manifest == Some(prior.manifest),
            });
            match (key_answer(released), prior) {
                (KeyAnswer::Open, _) | (_, None) => {}
                (KeyAnswer::Foreign, Some(_)) => {
                    let kind = public::KEY_CONFLICT;
                    return Err(Anomaly::from_code(kind.code(), "The released publication key names a different manifest"));
                }
                (KeyAnswer::Gone, Some(prior)) => return Err(release_refusal(prior)),
            }
        }
        Ok(())
    }

    /// The rights to the rows whose units a part names come before any answer about those units.
    async fn require_stage_rights(
        &mut self, part: &rtdb_tx::publication::Part, units: &rtdb_tx::publication::StageUnits, visibility: &DecisionScope,
    ) -> Result<()> {
        if !publication_flow_step::check_stage_rights(units.is_empty(), visibility.writes_every_label()) { return Ok(()); }
        let read = self.erasure_reader.require_reading()?;
        self.write_view().durable_lookup(TransactState::staged_guard_reads(), |state, reads| {
            state.require_stage_rights(reads, part, read.erasures(), visibility)
        }).await?;
        Ok(())
    }

    pub(super) async fn require_staging_units_open(&mut self, units: &rtdb_tx::publication::StageUnits) -> Result<()> {
        if units.is_empty() { return Ok(()); }
        self.erasure_work().refresh_ledgers_now().await?;
        let read = self.erasure_reader.require_reading()?;
        let reads = self.durable_transactions()?.staging_unit_reads(units);
        self.write_view().durable_lookup(reads, |state, reads| state.require_staging_units_open(reads, units, read.erasures())).await?;
        Ok(())
    }

    async fn require_open_publication(&self, id: &rtdb_tx::publication::PublicationId) -> Result<()> {
        let key = id.receipt_key();
        self.write_view().durable_lookup(BTreeSet::new(), |state, reads| {
            state.require_open_publication(reads, &key)
        }).await?;
        Ok(())
    }

    /// Orders all parts as one typed decision and releases their stock only with the applied receipt.
    pub(super) async fn publish_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed_model::submit::HistoryWindow>,
        visibility: DecisionScope,
    ) -> Result<Receipt> {
        self.publish_publication_ordered(admission, id, manifest, tail, within, visibility, Default::default(), false, None, None, None, Default::default(), None).await
    }

    /// Orders Publish under the caller's reservation turn and classifies retained results before fresh admission.
    pub(in crate::pipeline) async fn publish_publication_ordered(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        manifest: [u8; 32], tail: Option<&rtdb_tx::publication::Part>, within: Option<rtdb_typed_model::submit::HistoryWindow>,
        visibility: DecisionScope, turn: rtdb_typed_model::reservation::Turn,
        require_turn_support: bool, custody_edep: Option<u64>,
        write_admission: Option<WriteAdmission>,
        generation_lease: Option<rtdb_typed_model::generation_floor::GenerationLease>,
        adoption: rtdb_typed_model::erase::binding::AdoptionEvidence, looked_up: Option<Arc<rtdb_erase_ledger::looked_up::OwnAnswers>>,
    ) -> Result<Receipt> {
        let call = &PublishCall {
            admission, id, manifest, tail, within, require_turn_support, custody_edep,
            client_admission_tag: write_admission.as_ref().and_then(|admission| admission.client_tag.clone()),
        };
        let terms = PublishTerms { visibility, turn, write_admission, generation_lease, adoption, looked_up };
        let first = lent(publish_run::begin::<_, Receipt, _, Anomaly>(terms), self);
        let Ok((end, _)) = drive(first, |(ask, db)| async move {
            let told = match ask {
                Ask::Lookup => Told::Found(heard(db.earlier_decision(call).await)),
                Ask::Settle => Told::Settled(heard(db.settle_earlier_decision().await)),
                Ask::Prepare(terms) => Told::Prepared(heard(db.prepare_decision(call, terms).await)),
                Ask::Decide(decision) => Told::Decided(heard(db.send_decision(decision).await)),
                Ask::Retire => Told::Settled(heard(db.retire_staged_payload_keys().await)),
            };
            Ok::<_, Infallible>((told, db))
        }).await;
        end.map_err(|refusal| match refusal {
            Refusal::NotSent(error) | Refusal::TurnedDown(error) | Refusal::Open(error) => error,
            Refusal::Unsettled(error) => error.with_prior_use_unknown(),
            Refusal::Stray => super::order_error("A step of the publication answered another one").with_prior_use_unknown(),
        })
    }

    /// The receipt of an earlier send, on evidence that no newer end of the log exists.
    async fn earlier_decision(&mut self, call: &PublishCall<'_>) -> Result<Option<Receipt>> {
        use rtdb_tx::publication::publish_intent;

        let &PublishCall { admission, id, manifest, tail, within, custody_edep, ref client_admission_tag, .. } = call;
        let current = self.refresh_publication(admission, id).await.map_err(Anomaly::with_prior_use_unknown)?;
        self.require_locally_clear().map_err(Anomaly::with_prior_use_unknown)?;
        if !publication_flow_step::earlier_decision_is_writer(matches!(self.role(), crate::pipeline::Role::Writer(_))) {
            return Err(no_writer().with_prior_use_unknown());
        }
        let key = id.receipt_key();
        let intent = rtdb_tx::publication::retained_intent(
            publish_intent(manifest, tail, within), custody_edep, client_admission_tag.as_ref().map(ClientAdmissionTag::commitment),
        );
        let applied = self.applied_prefix()?;
        let (retry, _) = self.write_view().durable_lookup(BTreeSet::new(), |state, reads| {
            state.retry_publication(reads, &key, intent)
        }).await.map_err(Anomaly::with_prior_use_unknown)?;
        // The refresh above is the evidence, for a recorded answer and for a refusal of its key alike.
        match current {
            Some(current) => Recorded::at(applied, retry).answer(&current),
            None => Err(no_writer().with_prior_use_unknown()),
        }
    }

    /// Resumes the erasure that a retained decision owes. Its answer waits for that.
    async fn settle_earlier_decision(&mut self) -> Result<()> {
        self.require_admitted(RequestKind::Write)?;
        self.erasure_work().finish_owed_erasure().await?;
        self.retire_staged_payload_keys().await
    }

    /// Checks the order of a publication that has no decision, and assembles its staged parts. A decision in a history that was
    /// lost is excluded only by a release of the key or by a part that is staged here, so every other failure before that is open.
    async fn prepare_decision(
        &mut self, call: &PublishCall<'_>, terms: PublishTerms,
    ) -> Result<(GuardedWrite, TransactionOrder<'static>)> {
        let &PublishCall { admission, id, manifest, require_turn_support, .. } = call;
        let PublishTerms { visibility, turn, write_admission, generation_lease, adoption, looked_up } = terms;
        self.require_admitted(RequestKind::Write).map_err(Anomaly::with_prior_use_unknown)?;
        self.require_unreleased_publication(id, manifest).await.map_err(release_lookup_failure)?;
        let order = self.require_publication_order(admission).await.map_err(Anomaly::with_prior_use_unknown)?;
        if require_turn_support {
            self.require_dedicated_turn().map_err(Anomaly::with_prior_use_unknown)?;
        }
        self.require_keyed_turn(&turn).map_err(Anomaly::with_prior_use_unknown)?;
        let pages = self.publication_pages().await.map_err(Anomaly::with_prior_use_unknown)?;
        self.erasure_work().refresh_ledgers_now().await.map_err(Anomaly::with_prior_use_unknown)?;
        let directory = crate::publication::Directory::new(&pages, &self.options.memory);
        let read = self.erasure_reader.require_reading().map_err(Anomaly::with_prior_use_unknown)?;
        let current = self.require_prefix().map_err(Anomaly::with_prior_use_unknown)?.transactions.head().with_lineage_erasures(Arc::clone(read.erasures()));
        let current = looked_up.as_ref().map_or_else(|| current.clone(), |own| current.asking(own));
        // A successor of a declared loss starts with no staged part. A publication it holds neither a receipt nor a part of
        // may have been published in the history that was lost, so its absence does not say that nothing applied.
        if current.meta.succeeds_loss().is_some()
            && !directory.holds(current.meta.staging_root(), id).await.map_err(Anomaly::with_prior_use_unknown)?
        {
            return Err(Anomaly::from_code(Kind::Conflict(ConflictKind::RetryHistoryLost).code(),
                "The database continues a lost history and holds no part or receipt of this publication").with_prior_use_unknown());
        }
        let terms = PublishTerms { visibility, turn, write_admission, generation_lease, adoption, looked_up };
        let request = self.build_publish_request(&directory, &current, call, terms).await?;
        pages.finish().await?;
        Ok((request, order))
    }

    async fn build_publish_request(
        &self, directory: &crate::publication::Directory<'_>,
        current: &rtdb_tx::transact::HeadState, call: &PublishCall<'_>, terms: PublishTerms,
    ) -> Result<GuardedWrite> {
        let &PublishCall { admission, id, manifest, tail, within, custody_edep, ref client_admission_tag, .. } = call;
        let client_admission_tag = client_admission_tag.clone();
        let PublishTerms { visibility, turn, write_admission, generation_lease, adoption, looked_up } = terms;
        let predecessor_position = self.require_prefix()?.stream.version(self.require_prefix()?.head)?.0;
        let holds = rtdb_reclaim_ledger::held_answers::HeldAnswers::new(
            self.buffers.object_store().ephemeral_custody(), self.options.database, self.options.lineage_keys.object_names().clone(),
        );
        let request = directory.prepare_publish(current.meta.staging_root(), id, manifest, tail, within, visibility, current.snapshot(), predecessor_position).await?
            .with_custody_edep(custody_edep)?
            .with_client_admission_tag(client_admission_tag)
            .with_permit_provenance(write_admission.map(|admission| admission.provenance))?
            .with_generation_lease(generation_lease)
            .with_decision(crate::pipeline::bind_decision(self.buffers.object_store().keys().entropy().as_ref(), admission.request)?)
            .with_binding_adoption(Arc::new(adoption))
            // Publish always binds the writer epoch, including a terminal-only publication.
            .open_adapter_witnesses(self.options.database, self.tokens.as_ref(), &holds, &self.answer_floor, true).await
            .with_turn(turn);
        Ok(match looked_up {
            Some(own) => request.with_looked_up(own),
            None => request,
        })
    }

    async fn send_decision(&mut self, decision: (GuardedWrite, TransactionOrder<'static>)) -> Result<Decided<Receipt>> {
        let (request, order) = decision;
        let resolved = self.apply_serial_transaction(&request, order, rtdb_tx_contract::premises::FreshPremises::NONE).await.map_err(publish_order_failure)?;
        let again = match &resolved.receipt.adapter {
            Some(rtdb_typed_model::submit::Evidence::Unrecorded(refusal)) => {
                let cause = refusal;
                publication_flow_step::publish_retry_again(
                    matches!(cause, rtdb_typed_model::submit::Refusal::DescendantBindingUnread { .. }),
                    matches!(cause, rtdb_typed_model::submit::Refusal::BindingProbeRetired),
                    matches!(cause, rtdb_typed_model::submit::Refusal::BindingProposalExpired { .. }),
                )
            }
            _ => false,
        };
        Ok(Decided { receipt: resolved.into_receipt(), again })
    }

    pub(super) async fn begin_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
    ) -> Result<TransactionOrder<'static>> {
        self.refresh_publication(admission, id).await?;
        self.require_publication_order(admission).await
    }

    async fn refresh_publication(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
    ) -> Result<Option<ReceiptsNow>> {
        let current = self.refresh_write_receipts().await?;
        if !publication_flow_step::publication_key_len_valid(id.key.as_bytes().len()) {
            return Err(Anomaly::from_code(rtdb_domain::errors::INVALID_IDEMPOTENCY_KEY, "A publication key must contain 16 to 64 bytes"));
        }
        let head_log = rtdb_value::coord::LogId::of(self.applied_head()?.cut().basis.database);
        if !publication_flow_step::publication_database_matches(id.database == admission.writer.db_log, id.database == head_log) {
            return Err(Anomaly::from_code(public::PUBLICATION_WRONG_DATABASE.code(),
                "The publication belongs to another database"));
        }
        Ok(current)
    }

    async fn require_publication_order(&self, admission: PublicationAdmission) -> Result<TransactionOrder<'static>> {
        self.require_admitted(RequestKind::Write)?;
        let epoch = admission.writer.epoch;
        match admission.grant {
            Some(rtdb_typed_model::submit::SubmitGrant { expiry, erases }) => {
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

    async fn finalize_staging_edit(
        &mut self, edit: rtdb_fold_persisted::history::StagingRootEdit, install: StagingRootInstall<'_>,
    ) -> Result<rtdb_fold_persisted::history::StagingRootEdit> {
        match install {
            StagingRootInstall::Stage { lease_until, lease_cutoff, .. } => {
                let witnessed = self.seat.phase.writer().ok_or_else(no_writer)?.keeper_time.witness().await?;
                let at = self.publication_decision_time(witnessed.upper())?;
                self.require_live_publication_time(at, lease_cutoff).await?;
                if !within_longest(lease_until.0, witnessed.lower().0) {
                    return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                        "A stage lease exceeds thirty seconds at the ordered decision"));
                }
                Ok(edit.at_stage_decision(at, Some(lease_cutoff))?)
            }
            StagingRootInstall::Abandon => Ok(edit),
        }
    }

    /// Commits the directory built by one Stage or Abandon over the current staging stock.
    /// The caller stores the immutable directory before requesting this installation.
    pub(super) async fn commit_staging_root(
        &mut self, admission: PublicationAdmission, id: &rtdb_tx::publication::PublicationId,
        edit: rtdb_fold_persisted::history::StagingRootEdit, install: StagingRootInstall<'_>,
    ) -> Result<()> {
        let order = self.begin_publication(admission, id).await?;
        let staging_limit = match install {
            StagingRootInstall::Stage { units, staging_limit, manifest, .. } => {
                self.require_staging_units_open(units).await?;
                self.require_open_publication(id).await?;
                self.require_unreleased_publication(id, manifest).await?;
                if let TransactionOrder::Granted { expiry: expires_at, .. } = order {
                    self.require_grant_unexpired(expires_at)?;
                }
                staging_limit
            }
            StagingRootInstall::Abandon => 0,
        };
        let epoch = self.authority()?;
        let current = self.require_prefix()?.transactions.head().meta.staging_root();
        if current != &edit.predecessor {
            return Err(Anomaly::publication_moved(PublicationMoveCause::Root, "The staged-publication directory moved"));
        }
        let charged = current.charged_bytes();
        if !permits(charged, edit.next.charged_bytes(), staging_limit) {
            return Err(Anomaly::from_code(crate::errors::STAGING_EXHAUSTED, "The staging stock has insufficient bytes"));
        }
        let edit = self.finalize_staging_edit(edit, install).await?;
        if publication_flow_step::commit_staging_root_noop(edit.predecessor == edit.next) { return Ok(()); }
        self.writes().append_sections(epoch, rtdb_history::Entry::single(&edit)?).await
    }

    pub(super) fn publication_decision_time(&self, witness_upper: Timestamp) -> Result<Timestamp> {
        let assigned = self.census_moment_at(witness_upper)?;
        let order_time = self.durable_transactions()?.head().meta.publication_order_time();
        Ok(Timestamp(publication_flow_step::publication_order_decision_time(assigned.0, order_time.0)))
    }

    pub(super) async fn require_live_publication_time(&mut self, at: Timestamp, cutoff: Timestamp) -> Result<()> {
        let meta = &self.durable_transactions()?.head().meta;
        let lapse = lapse(at.0, cutoff.0, meta.publication_order_time().0);
        if let Lapse::Live = lapse { return Ok(()); }
        if let Lapse::Unrecorded = lapse {
            let root = meta.staging_root().clone();
            let clock = StagingRootEdit::new(root.clone(), root).at_stage_decision(at, None)?;
            let epoch = self.authority()?;
            self.writes().append_sections(epoch, rtdb_history::Entry::single(&clock)?).await?;
        }
        Err(Anomaly::publication_moved(PublicationMoveCause::Lease, "The staged lease is not live at the ordered cut"))
    }
}

/// The effect that an error has says whether it excludes every send of the publication.
fn heard<T>(result: Result<T>) -> Outcome<T, Anomaly, Anomaly> {
    result.map_or_else(|error| failed(error.effect(), error), Outcome::Done)
}

fn release_lookup_failure(error: Anomaly) -> Anomaly {
    let write = after_release_lookup(&error.kind, error.code.detail);
    error.with_write(write)
}

// Ordering can recheck scope, expiry and the turn after opening the staged parts.
fn publish_order_failure(error: Anomaly) -> Anomaly {
    let rechecked = [crate::errors::WORKLOAD_GRANT, rtdb_tx_contract::errors::RESERVATION_EXPIRED, rtdb_tx_contract::errors::RESERVATION_INVALID]
        .contains(&error.code);
    let write = after_order(&error.kind, error.code.detail, rechecked);
    error.with_write(write)
}
