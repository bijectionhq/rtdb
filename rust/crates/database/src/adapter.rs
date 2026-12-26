use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_erasure::settlement::{CommittedErase, ErasureRecords, KeptErase, RetiredErase};
use rtdb_log::sealed_frame::SealedFrame;
use rtdb_tx::publication::{Part, PartKey, PublicationId};
use rtdb_typed::{held_losses::HeldLosses, submit::HistoryWindow};
use rtdb_value::{hash::Digest, labels::DecisionVisibility};
use rtdb_tx::adapter::AdapterSubmitOptions;
use rtdb_tx::transact::Receipt;
use rtdb_writer::publication::{PublicationAdmission, StagedPart};

use {
    rtdb_value::{error::{Anomaly, Result}, timestamp::Timestamp, coord::TimedCut as Cut},
    rtdb_typed::submit::{AdapterHandoff, AdapterReceipt, AdapterWriter, Submit},
    rtdb_log::writer_seal::WriterSeal,
};

use super::DatabaseHandle;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod adapter_step;
use adapter_step::Teller;

fn adapter_answer(receipt: Receipt) -> AdapterReceipt {
    let receipt = receipt.into_answer();
    AdapterReceipt {
        basis: receipt.basis, system_time: receipt.system_time, adapter: receipt.adapter, reservation_guard: receipt.reservation_guard,
        admission: receipt.admission.map(|admission| admission.encoded().to_vec()),
        decision: receipt.decision, replayed: receipt.replayed,
    }
}

/// The durable erase records of the database `site` writes.
fn erasure_records(site: &rtdb_writer::EraseSite) -> ErasureRecords<'_> {
    ErasureRecords::new(&site.store, &site.domain, site.database, site.masking_marks())
}

/// One erase operation as its ledger entry records it, or as its stored receipt does once the entry is retired.
pub(crate) struct RecordedErase {
    /// Absent where the record counted nothing.
    pub(crate) held_losses: Option<HeldLosses>,
    /// The final state of a retired erase.
    pub(crate) retired: Option<rtdb_typed::purge::ErasureState>,
}

fn unrecorded() -> Anomaly { Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is recorded at this operation ordinal") }

/// What a ledger entry says of the operation at `ordinal`.
fn entry_answer(erase: Option<CommittedErase>, ordinal: u32) -> Result<RecordedErase> {
    let held = erase.as_ref().map(|erase| erase.entry().erase_ordinals.contains(&ordinal));
    if !adapter_step::is_recorded(held) { return Err(unrecorded()); }
    Ok(RecordedErase { held_losses: erase.and_then(|erase| erase.entry().held_losses.get(&ordinal).cloned()), retired: None })
}

/// What the receipt of a retired erase says of the operation at `ordinal`.
fn receipt_answer(mut retired: RetiredErase, ordinal: u32) -> Result<RecordedErase> {
    if !adapter_step::is_recorded(Some(retired.erase_ordinals.contains(&ordinal))) { return Err(unrecorded()); }
    Ok(RecordedErase { held_losses: retired.held_losses.remove(&ordinal), retired: Some(retired.state) })
}

/// The state of an erase and what the operation that was asked for took from the holds.
type KeptState = (rtdb_typed::purge::ErasureState, Option<HeldLosses>);

fn answers(ordinals: &BTreeSet<u32>, ordinal: Option<u32>) -> bool {
    adapter_step::answers_ordinal(ordinal.map(|ordinal| ordinals.contains(&ordinal)))
}

fn losses_of(losses: &BTreeMap<u32, HeldLosses>, ordinal: Option<u32>) -> Option<HeldLosses> {
    ordinal.and_then(|ordinal| losses.get(&ordinal).cloned())
}

/// What a last word says, where it answers for `ordinal`.
fn last_word(last: RetiredErase, ordinal: Option<u32>) -> Option<KeptState> {
    if !answers(&last.erase_ordinals, ordinal) { return None; }
    let lost = losses_of(&last.held_losses, ordinal);
    Some((last.state, lost))
}

/// One erase of an ancestor, as this database can still tell of it.
pub(crate) struct InheritedErase {
    pub(crate) state: rtdb_typed::purge::ErasureState,
    /// Absent where the record counted nothing.
    pub(crate) held_losses: Option<HeldLosses>,
    /// The signed births that lead from this database to the issuer, the nearest first.
    pub(crate) births: Vec<rtdb_log::sealed_frame::SealedBirth>,
}

impl DatabaseHandle {
    /// The erase that the ancestor `issuer` recorded at `position`, whose `ordinal` operation is asked for if one is named. The
    /// issuer can have ended, so nobody else answers. `None` where nothing that is kept speaks for the erase, or where the
    /// ancestry can not be proved to whoever asked: an answer in another database's name needs that proof.
    pub(crate) async fn inherited_erase(
        &self, issuer: rtdb_value::coord::DatabaseId, position: u64, ordinal: Option<u32>,
    ) -> Result<Option<InheritedErase>> {
        let site = self.writes.erase_site().await?;
        let records = ErasureRecords::new(&site.store, &site.domain, issuer.uuid(), site.masking_marks());
        let Some((state, held_losses)) = Self::kept_state(&site, &records, issuer, position, ordinal).await? else { return Ok(None) };
        Ok(self.writes.births_from(issuer).await?.map(|births| InheritedErase { state, held_losses, births }))
    }

    /// What `records`, those of `issuer`, still say of its erase at `position`.
    async fn kept_state(
        site: &rtdb_writer::EraseSite, records: &ErasureRecords<'_>, issuer: rtdb_value::coord::DatabaseId, position: u64,
        ordinal: Option<u32>,
    ) -> Result<Option<KeptState>> {
        match records.kept(position).await? {
            Some(KeptErase::Receipt(last) | KeptErase::Unproven(last)) => Ok(last_word(last, ordinal)),
            Some(KeptErase::Entry(entry)) if answers(&entry.entry().erase_ordinals, ordinal) => {
                let state = Self::entry_state(site, records, issuer, position).await?;
                Ok(state.map(|state| (state, losses_of(&entry.entry().held_losses, ordinal))))
            }
            Some(KeptErase::Entry(_)) => Ok(None),
            // The issuer's own records went with its region, and the image of this family can have brought the erase.
            None => Ok(records.carried(position, site.database).await?.and_then(|carried| last_word(carried, ordinal))),
        }
    }

    /// The state of the erase that `issuer` has an entry for at `position`. The entry can go between two reads. What is left
    /// then speaks for the erase.
    async fn entry_state(
        site: &rtdb_writer::EraseSite, records: &ErasureRecords<'_>, issuer: rtdb_value::coord::DatabaseId, position: u64,
    ) -> Result<Option<rtdb_typed::purge::ErasureState>> {
        let erased = rtdb_value::coord::Cut::new(issuer.0, position);
        // No pin of this head is one that the issuer took.
        let error = match Self::live_erase_status(site, records, erased, |_| 0).await {
            Ok(state) => return Ok(Some(state)),
            Err(error) => error,
        };
        match records.kept(position).await? {
            Some(KeptErase::Receipt(last) | KeptErase::Unproven(last)) => Ok(Some(last.state)),
            Some(KeptErase::Entry(_)) => Err(error),
            None => Ok(None),
        }
    }

    /// Only a recorded typed operation may be signed. The immutable archive replaces the ledger at retirement, and either
    /// one says what the operation took from the holds.
    pub(crate) async fn recorded_erase(&self, position: u64, ordinal: u32) -> Result<RecordedErase> {
        let site = self.writes.erase_site().await?;
        let records = erasure_records(&site);
        match records.committed(position).await {
            Ok(erase) => entry_answer(erase, ordinal),
            Err(error) if error.code == rtdb_erase_ledger::errors::ERASE_RETIRED => {
                receipt_answer(records.retired(position).await?.ok_or(error)?, ordinal)
            }
            Err(error) => Err(error),
        }
    }

    pub async fn adapter_writer(&self) -> Result<AdapterWriter> {
        self.writes.adapter_writer().await
    }

    pub async fn adapter_submit(
        &self, epoch: u64, principal: [u8; 32], submit: Submit,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        self.adapter_submit_ordered(epoch, principal, submit, grant, visibility, Default::default(), None, AdapterSubmitOptions::default(), Default::default(), None, None, None).await
    }

    pub async fn adapter_submit_ordered(
        &self, epoch: u64, principal: [u8; 32], submit: Submit,
        grant: Option<rtdb_typed::submit::SubmitGrant>, visibility: rtdb_value::labels::DecisionVisibility,
        turn: rtdb_typed::reservation::Turn, work: Option<rtdb_typed::submit::SubmitWork>, options: AdapterSubmitOptions,
        fences: rtdb_tx::transact::FencePremises, custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(AdapterReceipt, Option<rtdb_log::sealed_frame::SealedFrame>)> {
        let (receipt, seal) = self.writes.adapter_submit_with_fences(epoch, principal, submit, grant, visibility, turn, work, options, fences, custody_edep, write_admission, descendant_reader).await?;
        Ok((adapter_answer(receipt), seal))
    }

    pub async fn redeem_adapter_conflict(
        &self, epoch: u64, conflict: rtdb_typed::reservation::AfterConflict,
        deadline: Timestamp,
    ) -> Result<rtdb_typed::reservation::Grant> {
        self.writes.redeem_reservation_conflict(epoch, conflict, deadline).await
    }

    pub async fn adapter_handoff(&self, from_epoch: Option<u64>) -> Result<AdapterHandoff> {
        self.writes.adapter_handoff(from_epoch).await
    }

    pub(crate) async fn stage_publication(
        &self, admission: PublicationAdmission, id: PublicationId, key: PartKey, expected: Option<Digest>, part: Part,
        visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Result<StagedPart> {
        self.writes.stage_publication_part(admission, id, key, expected, part, visibility).await
    }

    pub(crate) async fn publish_publication(
        &self, admission: PublicationAdmission, requirement: rtdb_history::commit_proof::CommitRequirement,
        id: PublicationId, manifest: Digest, terminal: Option<&Part>, within: Option<HistoryWindow>,
        visibility: DecisionVisibility, turn: rtdb_typed::reservation::Turn, require_turn_support: bool, custody_edep: Option<u64>,
        write_admission: Option<rtdb_domain::admission::WriteAdmission>,
        generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
        descendant_reader: Option<Arc<dyn rtdb_typed::erase::binding::DescendantBindingReader>>,
    ) -> Result<(AdapterReceipt, Option<SealedFrame>)> {
        let (receipt, seal) = self.writes.publish_publication_with_edep(admission, requirement, id, manifest, terminal.cloned(), within, visibility, turn, require_turn_support, custody_edep, write_admission, generation_lease, descendant_reader).await?;
        Ok((adapter_answer(receipt), seal))
    }

    pub(crate) async fn abandon_publication(
        &self, admission: PublicationAdmission, id: PublicationId, manifest: Digest,
    ) -> Result<u64> {
        self.writes.abandon_publication(admission, id, manifest).await
    }

    /// The recorded answer of the submit `principal` sent under `retry_key`, with its frame. It states what was decided and
    /// not that an erase in it was acknowledged in time.
    pub async fn recorded_adapter_answer(
        &self, principal: &[u8; 32], retry_key: &rtdb_value::retry_identity::RetryIdentity,
        requirement: rtdb_history::commit_proof::CommitRequirement,
    ) -> Result<(AdapterReceipt, Option<SealedFrame>)> {
        let receipt = self.writes.tx_status(&rtdb_typed::submit::receipt_key(principal, retry_key)).await?;
        let frame = self.writes.reopen_adapter_frame(receipt.clone(), requirement).await?;
        Ok((adapter_answer(receipt), frame))
    }

    pub async fn adapter_tip_seal(&self) -> Result<Option<rtdb_log::sealed_frame::CommittedTip>> {
        self.writes.adapter_tip_seal().await
    }

    pub async fn adapter_exact_seal(&self, position: u64) -> Result<Option<WriterSeal>> {
        if let Some(followed) = self.followed() {
            return Ok(followed.replica.cut_evidence(position).await?.map(|frame| frame.witness));
        }
        self.writes.adapter_exact_seal(position).await
    }

    pub async fn adapter_cut_evidence(&self, position: u64) -> Result<Option<rtdb_log::sealed_frame::SealedFrame>> {
        if let Some(followed) = self.followed() {
            return followed.replica.cut_evidence(position).await;
        }
        self.writes.adapter_cut_evidence(position).await
    }

    /// What opens the cut of an evidenced read: its frame, or this database's birth record for inherited history.
    pub async fn read_cut_opening(&self, position: u64) -> Result<Option<rtdb_writer::cut_evidence::CutOpening>> {
        if let Some(followed) = self.followed() {
            return followed.replica.read_cut_opening(position).await;
        }
        self.writes.read_cut_opening(position).await
    }

    /// [`Self::read_cut_opening`] on a view of a parked or ended database, whose last segments `log` can still hold.
    pub async fn read_parked_cut_opening(
        &self, position: u64, log: &rtdb_log::DatabaseLog,
    ) -> Result<Option<rtdb_writer::cut_evidence::CutOpening>> {
        self.writes.read_parked_cut_opening(position, log).await
    }

    pub async fn adapter_scope(&self, writer_epoch: u64, pool: Option<&str>) -> Result<()> {
        match &self.reader {
            Some(reader) => reader.check(writer_epoch, pool).await,
            None => self.writes.require_scope_in_pool(writer_epoch, pool).await,
        }
    }

    pub async fn pin_feed(
        &self, name: &str, after: u64, until: Timestamp, class: rtdb_history::history_pin::PinClass,
        terms: rtdb_history::history_pin::PinTerms,
    ) -> Result<Cut> {
        self.writes.pin_feed(name, after, until, class, terms).await
    }

    pub async fn update_cursor_pin(
        &self, name: String, command: rtdb_history::history_pin::CursorPinCommand,
    ) -> Result<rtdb_history::history_pin::CursorPinGrant> {
        self.writes.update_cursor_pin(name, command).await
    }

    /// Raises the database's history floor to the batch at `requested`, clamped below what still reads it
    /// (spec/history.allium `RaiseFloor`).
    pub async fn raise_floor(&self, requested: u64) -> Result<rtdb_tx::floor::FloorRaise> {
        self.writes.raise_floor(requested).await
    }

    /// The state of the erase recorded at the batch `erased`, read at `head`: purged once its receipt is published, and
    /// from then on what that receipt says ([`ErasureRecords::published`]). It is published once this database's erase job
    /// covered its position and found the recovery region's copy of every keyring it punctured holding the punctures,
    /// with the evidence the job recorded, and otherwise owed by the purge target and the legal deadline. The serving
    /// region's punctures alone are not a purge: until every regional copy is gone the erase is pending, and overdue
    /// past its deadline (round 28 G4).
    /// The erase's admission time and legal deadline are those its ledger entry recorded before the erase was
    /// acknowledged, never recomputed here; a batch with no ledger entry recorded no erase, and is not found.
    /// The count of `sys.held` copies is the one that the erase's record fixed, however long ago its batch was collected.
    ///
    /// A position that this database inherited belongs to an erase of an ancestor. The state then names that one as the issuer.
    /// Where nothing kept speaks for the erase, the refusal is `ERASE_ISSUED_BY_ANCESTOR`. It never says that no erase was recorded.
    pub async fn erase_status(
        &self, erased: rtdb_value::coord::Cut, head: &super::read_capture::UnopenedHead,
    ) -> Result<rtdb_typed::purge::ErasureState> {
        let site = self.writes.erase_site().await?;
        let records = erasure_records(&site);
        let position = erased.position();
        if let Some(retired) = records.retired(position).await? {
            return Ok(retired.state);
        }
        let error = match Self::live_erase_status(&site, &records, erased, |time| head.pins_before(time)).await {
            Ok(state) => return Ok(state),
            Err(error) => error,
        };
        let (retired, unknown) =
            (error.code == rtdb_erase_ledger::errors::ERASE_RETIRED, error.code == crate::errors::UNKNOWN_ERASURE);
        match adapter_step::teller(retired, unknown, position) {
            Teller::Archive => records.retired(position).await?.map(|retired| retired.state).ok_or(error),
            Teller::Ancestor => self.ancestor_erase_status(position, error).await,
            Teller::Nobody => Err(error),
        }
    }

    /// The state of the erase at a position that an ancestor wrote. `refused` stands where this database wrote it itself.
    async fn ancestor_erase_status(&self, position: u64, refused: Anomaly) -> Result<rtdb_typed::purge::ErasureState> {
        use rtdb_writer::cut_evidence::PositionHolder;
        let PositionHolder::Ancestor(issuer) = self.writes.position_holder(position).await? else { return Err(refused) };
        let inherited = match issuer {
            Some(issuer) => self.inherited_erase(issuer, position, None).await?,
            None => None,
        };
        inherited.map(|inherited| inherited.state).ok_or_else(|| Anomaly::from_code(crate::errors::ERASE_ISSUED_BY_ANCESTOR,
            "An ancestor of this database wrote the position, and nothing that is kept says whether it erased there"))
    }

    /// The state of the erase at `erased` from the records of its issuer, which is the database of `site` or an ancestor of it.
    async fn live_erase_status(
        site: &rtdb_writer::EraseSite, records: &ErasureRecords<'_>, erased: rtdb_value::coord::Cut,
        backups: impl FnOnce(Timestamp) -> u64,
    ) -> Result<rtdb_typed::purge::ErasureState> {
        let issuer = rtdb_value::coord::DatabaseId(erased.database_id()).uuid();
        let Some(committed) = records.committed(erased.position()).await? else {
            return Err(Anomaly::from_code(crate::errors::UNKNOWN_ERASURE, "No erase is published at this position"));
        };
        let dues = site.erase_dues();
        let state = match records.published(&committed).await? {
            Some(purged) => purged,
            None => {
                let judged = records.debts(&committed).await?;
                let live = records.state(erased, &committed, backups).await?;
                let position = erased.position();
                // The pass that owed the audit may have lost its due to another one that finished.
                if let (rtdb_typed::purge::ErasureState::Pending { .. }, Some(dues)) = (&live, dues)
                    && records.audit_owed(position).await?
                {
                    dues.arm_erase(issuer, site.database).await?;
                }
                let review = rtdb_writer::due::AfterErase::review_archive(issuer, position);
                records.archive_settled(position, &committed, judged, live, async {
                    let Some(dues) = dues else { return Ok(()) };
                    dues.arm_after_erase(issuer, review, site.database).await
                }).await?
            }
        };
        if let (rtdb_typed::purge::ErasureState::Purged { .. }, Some(dues)) = (&state, dues) && issuer == site.database {
            // Ordered ledger removal has its own invitation, independent of exact review. The disposal of an ended issuer needs none.
            dues.arm_erase_collection(site.database).await?;
        }
        Ok(state)
    }
}

impl DatabaseHandle {
    /// Co-located ingress supplies authenticated authority, never a guest-selected principal.
    pub async fn exec_procedure(
        &self, registry: &rtdb_typed::procedure::Registry, call: rtdb_typed::procedure::ExecProcedure,
        principal: Digest, visibility: DecisionVisibility, grant: Option<rtdb_typed::submit::SubmitGrant>,
    ) -> std::result::Result<Result<(AdapterReceipt, Option<SealedFrame>)>, rtdb_typed::procedure::Refusal> {
        let epoch = call.epoch;
        let submit = registry.bind(call)?;
        let options = AdapterSubmitOptions { is_writer_bound: true, ..Default::default() };
        Ok(self.adapter_submit_ordered(epoch, principal, submit, grant, visibility,
            Default::default(), None, options, Default::default(), None, None, None).await)
    }
}
