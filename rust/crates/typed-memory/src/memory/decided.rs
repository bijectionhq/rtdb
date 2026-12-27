//! A decision that took a position, in a form that installs it again without the request.
//!
//! An embedded owner journals [`DecidedSubmit::encode`] and nothing of the request. The record holds the answer, the writes
//! and what else the applied arm did ([`ArmEffects`]). Of the request it holds the identity and a commitment to each part,
//! so no guard, condition or operation stands in a journal that an erase does not reach. Installing it judges nothing: the
//! live decision installs the same record, so both leave one state.

use super::{*, ancestry::{Ancestry, Step}, decided_step};
use rtdb_typed::submit::{ArmEffects, Branch, Commitments, HistoryWindow, Part, WindowSide};
use rtdb_value::{epochs::StructuralMask, retry_identity::RetryIdentity};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decided_w29_step;

const FORM: &[u8; 32] = b"rtdb.memory/decided-submit/v6\0\0\0";
/// What the names of all its forms begin with.
const FORMS: &[u8] = b"rtdb.memory/decided-submit/v";

type Window = (Option<Timestamp>, Option<Timestamp>);

/// What a submission's fingerprint is taken over. No field holds the content of a part.
#[derive(Clone, Debug, PartialEq)]
pub(super) struct Identity {
    database_id: [u8; 32],
    pub(super) retry_key: RetryIdentity,
    pub(super) within: Option<HistoryWindow>,
    fence_lineage: Option<rtdb_typed::fence::FenceLineageName>,
    parts: Commitments,
}

impl Identity {
    /// The caller has resolved the literal unions of `submit`'s guards, so that both spellings are one request.
    pub(super) fn of(submit: &Submit) -> Result<Self, Refusal> {
        let commit = |part: Part, content: &dyn Fn(&mut Sha256Writer) -> bincode::Result<()>| {
            let blinding = submit.blinding.map(|blinding| blinding.of_part(part));
            let mut writer = Sha256Writer::new(part.commit(b"rtdb.memory/typed-submit/v3/", &submit.retry_key, blinding.as_ref()));
            content(&mut writer).map_err(|_| Refusal::EvidenceUnavailable)?;
            Ok::<Digest, Refusal>(writer.finalize())
        };
        let condition = submit.alternative.as_ref().map(|alternative| &alternative.condition);
        Ok(Self {
            database_id: submit.database_id,
            retry_key: submit.retry_key.clone(),
            within: submit.within,
            fence_lineage: submit.fence_lineage.clone(),
            parts: Commitments {
                premises: (!submit.guards.is_empty() || condition.is_some()).then(|| commit(Part::Premises, &|into| {
                    bincode::serialize_into(into, &(&submit.guards, condition, submit.procedure_digest()))
                })).transpose()?,
                primary: commit(Part::Primary, &|into| bincode::serialize_into(into, &submit.ops))?,
                alternative: submit.alternative.as_ref().map(|alternative| commit(Part::Alternative, &|into| {
                    bincode::serialize_into(into, &alternative.on_false)
                })).transpose()?,
            },
        })
    }

    /// The one composition of a fingerprint, for a live request, its resend and a record alike.
    pub(super) fn fingerprint(&self, cover: Option<u64>) -> Result<Digest, Refusal> {
        let mut writer = Sha256Writer::new(Sha256::new_with_prefix(b"rtdb.memory/typed-submit/v3\0"));
        bincode::serialize_into(&mut writer, &(&self.database_id, &self.retry_key, &self.within, &self.fence_lineage, &self.parts))
            .map_err(|_| Refusal::EvidenceUnavailable)?;
        let base: Digest = writer.finalize();
        Ok(match cover {
            Some(cover) => Sha256::new_with_prefix(b"rtdb.memory/custody-edep/v1\0")
                .chain_update(base).chain_update(cover.to_be_bytes()).finalize().into(),
            None => base,
        })
    }
}

/// One decided submission, applied or refused, at the position it took.
#[derive(Clone, Debug, PartialEq)]
pub struct DecidedSubmit {
    /// The log it was decided on.
    pub(super) predecessor: Ancestry,
    pub(super) principal: Digest,
    pub(super) request: Identity,
    /// The custody position the request named, which the fingerprint binds and an applied write raises.
    pub(super) cover: Option<u64>,
    pub(super) fingerprint: Digest,
    pub(super) recorded: Recorded,
    /// What it wrote: an applied arm's writes, or the bounds a refusal reclaimed.
    pub(super) writes: Vec<Write>,
    pub(super) arm: ArmEffects,
    /// The units its receipt depends on besides those of the rows it wrote.
    pub(super) units: BTreeSet<UnitDigest>,
    pub(super) folded: Folded,
    /// The receipt answers no retry: it is of an erase and tells more than that it was applied.
    pub(super) withheld: bool,
}

impl DecidedSubmit {
    pub(super) fn of(
        predecessor: Ancestry, principal: Digest, request: &Submit, identity: Identity, cover: Option<u64>, head: Head,
        prepared: PreparedBatch, mut units: BTreeSet<UnitDigest>, folded: Folded,
    ) -> Result<Self, Refusal> {
        units.extend(request.denied_units(prepared.outcome()).iter().map(|unit| UnitDigest::of(unit)));
        let fingerprint = *prepared.fingerprint();
        let reclaimed = prepared.reclaimed_bounds().to_vec();
        let (recorded, writes, arm) = match prepared.into_outcome() {
            BatchOutcome::Writes { branch, writes, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials, .. } => {
                let ops = request.selected_ops(branch).ok_or(Refusal::EvidenceUnavailable)?;
                let arm = ArmEffects::of(ops, &row_deadlines)?;
                (Recorded::Applied {
                    head, branch, batch_digest: fingerprint, adds, condition_adds, row_deadlines, cancelled, erasures, fit_denials,
                    fences: Vec::new(),
                }, writes, arm)
            }
            BatchOutcome::Refused(cause) => (Recorded::Refused { head, cause }, reclaimed, ArmEffects::default()),
        };
        let mut decided = Self {
            predecessor, principal, request: identity, cover, fingerprint, recorded, writes, arm, units, folded, withheld: false,
        };
        decided.withheld = decided.erases() && !Evidence::from(decided.recorded.clone()).acknowledges_only(request);
        Ok(decided)
    }

    /// The position it took and its time.
    pub fn head(&self) -> Head {
        let (Recorded::Applied { head, .. } | Recorded::Refused { head, .. }) = &self.recorded;
        *head
    }

    pub fn retry_key(&self) -> &RetryIdentity { &self.request.retry_key }

    pub fn fingerprint(&self) -> &Digest { &self.fingerprint }

    /// The custody position bound by the submitted fingerprint. An observed zero is distinct from no observation.
    pub fn custody_cover(&self) -> Option<u64> { self.cover }

    /// A metadata-only applied decision may carry a host obligation even
    /// though it publishes no data dependency. The host need only retain
    /// this residual alongside its own lifecycle records.
    pub fn receipt_only_cover(&self) -> Option<u64> {
        decided_w29_step::residual_cover(self.branch().is_some(), self.stamps_state(), self.cover)
    }

    fn stamps_state(&self) -> bool {
        self.erases() || self.applied_writes().iter().any(|write| {
            matches!(write, Write::Put { .. } | Write::Delete { .. } | Write::Erase { .. } | Write::InstantSeries(_))
        })
    }

    fn receipt_key(&self) -> RetryIdentity { rtdb_typed::submit::receipt_key(&self.principal, &self.request.retry_key) }

    /// The digests of the units it closed, those no stored row carried included.
    pub fn closed_units(&self) -> &BTreeSet<UnitDigest> { &self.arm.closed }

    /// What the live decision answered.
    pub fn answer(&self) -> SubmitOrder {
        match &self.recorded {
            Recorded::Refused { head, cause } => SubmitOrder::RecordedRefusal { head: *head, cause: cause.clone() },
            applied @ Recorded::Applied { .. } => SubmitOrder::Settled(applied.clone().into()),
        }
    }

    pub(super) fn branch(&self) -> Option<Branch> {
        match &self.recorded {
            Recorded::Applied { branch, .. } => Some(*branch),
            Recorded::Refused { .. } => None,
        }
    }

    pub(super) fn erases(&self) -> bool { matches!(&self.recorded, Recorded::Applied { erasures, .. } if !erasures.is_empty()) }

    /// The erases that it applied, if there are any.
    fn own_erasures(&self) -> Option<&[[u8; 16]]> {
        match &self.recorded {
            Recorded::Applied { erasures, .. } if !erasures.is_empty() => Some(erasures.as_slice()),
            _ => None,
        }
    }

    /// The units that its receipt depends on, without those that it closed itself.
    fn receipt_units(&self, own_closed: &BTreeSet<UnitDigest>) -> BTreeSet<UnitDigest> {
        let mut units = self.units.clone();
        units.extend(self.applied_writes().iter().filter_map(written_units).flatten());
        units.retain(|unit| !own_closed.contains(unit));
        units
    }

    /// What an applied arm wrote, without the bounds a refusal reclaimed.
    pub(super) fn applied_writes(&self) -> &[Write] { if self.branch().is_some() { &self.writes } else { &[] } }

    /// The one form a journal keeps. It holds content of the rows written, and of a denied scope that the answer names.
    pub fn encode(&self) -> Result<Vec<u8>> {
        let mut out = FORM.to_vec();
        let window = self.request.within.map(|within| match within {
            HistoryWindow::NotBefore(not_before) => (Some(not_before), None),
            HistoryWindow::Before(before) => (None, Some(before)),
            HistoryWindow::Between { not_before, before } => (Some(not_before), Some(before)),
        });
        let recorded = self.recorded.checkpoint_bytes().map_err(|_| invalid())?;
        snapshot_write!(&mut out, (
            self.predecessor.0, self.principal, self.request.database_id, self.request.retry_key.as_bytes(), window,
            &self.request.fence_lineage, &self.request.parts, self.cover, self.fingerprint,
        ));
        snapshot_write!(&mut out, (recorded, &self.writes, &self.arm, &self.units, &self.folded.tables, self.folded.any, self.withheld));
        Ok(out)
    }

    /// Opens the whole of `bytes` or nothing: a cut record and bytes after its end are refused, and so is a record whose
    /// fingerprint is not that of its own parts. Another form of the record is refused as `EMBEDDED_FORMAT`.
    pub fn decode(bytes: &[u8]) -> Result<Self> {
        let (form, mut input) = bytes.split_first_chunk::<32>().ok_or_else(invalid)?;
        if form != FORM {
            if !form.starts_with(FORMS) { return Err(invalid()); }
            return Err(super::snapshot::other_format("another form of a decided submission", "form v6 of a decided submission"));
        }
        let input = &mut input;
        let (predecessor, principal, database_id, retry_key, window, fence_lineage, parts, cover, fingerprint):
            (Digest, Digest, [u8; 32], Vec<u8>, Option<Window>, _, Commitments, Option<u64>, Digest) = snapshot_read!(input);
        let (recorded, writes, arm, units, tables, any, withheld):
            (Vec<u8>, Vec<Write>, ArmEffects, BTreeSet<UnitDigest>, BTreeSet<[u8; 16]>, bool, bool) = snapshot_read!(input);
        if !input.is_empty() { return Err(invalid()); }
        let within = window.map(window_of).transpose()?;
        let decided = Self {
            predecessor: Ancestry(predecessor), principal,
            request: Identity { database_id, retry_key: RetryIdentity::decode_ledger_bytes(&retry_key)?, within, fence_lineage, parts },
            cover, fingerprint,
            recorded: Recorded::from_checkpoint_bytes(&recorded).map_err(|_| invalid())?,
            writes, arm, units, folded: Folded { tables, any }, withheld,
        };
        if decided.coherent() { Ok(decided) } else { Err(invalid()) }
    }

    fn payload_coherent(&self) -> bool {
        match &self.recorded {
            Recorded::Applied { batch_digest, row_deadlines, .. } =>
                decided_step::applied_payload_coherent(*batch_digest == self.fingerprint, row_deadlines.len(), self.arm.deadlines.len()),
            Recorded::Refused { .. } => self.arm == ArmEffects::default(),
        }
    }

    fn coherent(&self) -> bool {
        let head = self.head();
        let fp_ok = self.request.fingerprint(self.cover).is_ok_and(|fingerprint| fingerprint == self.fingerprint);
        decided_step::decided_coherent(
            head.time.is_some(), head.cut.through.0, head.cut.log.bytes() == self.request.database_id,
            fp_ok, self.withheld, self.erases(), self.payload_coherent(),
        )
    }
}

impl MemoryDatabase {
    pub(crate) fn install_decided(&mut self, decided: &DecidedSubmit) -> Result<SubmitOrder, Refusal> {
        let unavailable = |_: Anomaly| Refusal::EvidenceUnavailable;
        self.check_fault("submit").map_err(unavailable)?;
        let head = decided.head();
        let time = head.time.ok_or(Refusal::EvidenceUnavailable)?;
        let regressed = |db: &Self| Refusal::HistoryRegressed { head: db.head_at(db.head, db.state.time) };
        if self.member.is_none() { return Err(Refusal::EvidenceUnavailable); }
        if decided.request.database_id != LogId::of(DatabaseId(self.id)).bytes() || head.cut.log.bytes() != decided.request.database_id {
            return Err(regressed(self));
        }
        if self.receipts.contains_key(&decided.receipt_key()) { return Err(Refusal::KeyConflict); }
        self.check_pin_fence(&decided.principal, &decided.request.retry_key, decided.request.within)?;
        // An erase this member owes takes its own position first, as it did before the decision.
        if decided_w29_step::is_behind(head.cut.through.0, self.head, time.0, self.state.time.map(|last| last.0)) { return Err(regressed(self)); }
        self.resolve_before_write(time).map_err(unavailable)?;
        if self.head.checked_add(1) != Some(head.cut.through.0) || decided_w29_step::is_not_later(time.0, self.state.time.map(|last| last.0))
            || decided.predecessor != self.state.ancestry
        {
            return Err(regressed(self));
        }
        self.reservations.admit(self.id, decided.principal, None, time).map_err(|_| Refusal::EvidenceUnavailable)?;
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        let id = DatabaseId(self.id);
        if !family.open(id) { return Err(Refusal::EvidenceUnavailable); }
        self.require_erase_turn(&family, time)?;
        let erased = family.closed_units(id);
        let carries = family.reflect(id, &self.state).map_err(unavailable)?;
        let advance = self.state.structural_change(decided.applied_writes(), decided.erases()).map_err(|_| Refusal::EvidenceUnavailable)?;
        let (state, effects) = self.stage(decided, &advance, carries, &erased)?;
        self.commit(decided, state, effects, &mut family, &erased).map_err(older_wakes)?;
        self.settle_pins(&decided.principal, &decided.request.retry_key, decided.branch() == Some(Branch::Primary));
        Ok(decided.answer())
    }

    /// Fences the engine: it answers no read, takes no submission and exports no snapshot from here on. The owner calls it
    /// when it cannot tell that its journal holds a decision this engine has installed, and opens another engine from the
    /// journal. An owner that decides on a [`fork_snapshot`](Self::fork_snapshot), journals the record and only then installs
    /// it never has such a decision.
    /// This invalidates only this handle. It cannot retire a directory member
    /// or produce disposal evidence for the database.
    pub fn fence(&mut self) { self.clear_member(); }

    /// Whether the pins armed on the request leave its key free (`PinFenceSettlement`).
    pub(super) fn check_pin_fence(
        &mut self, principal: &Digest, retry_key: &RetryIdentity, within: Option<HistoryWindow>,
    ) -> Result<(), Refusal> {
        let has_settlements = self.retention.has_settlements();
        let refused = has_settlements && self.pin_request_refused(principal, retry_key);
        let within_fence = !has_settlements || refused || self.within_arm_fence(principal, retry_key, within.and_then(HistoryWindow::before));
        match decided_step::pin_fence_verdict(has_settlements, refused, within_fence) {
            decided_step::PinFenceVerdict::Allowed => Ok(()),
            decided_step::PinFenceVerdict::KeyConflict => Err(Refusal::KeyConflict),
            decided_step::PinFenceVerdict::OutsideLateWindow => {
                // A definite refusal, so the pins armed on it settle as refused.
                self.refuse_pin_request(principal, retry_key);
                Err(Refusal::OutsideWindow(WindowSide::Late))
            }
        }
    }

    /// The state `decided` leaves over this head, with nothing published.
    pub(super) fn stage(
        &self, decided: &DecidedSubmit, advance: &StructuralMask, carries: Cow<'_, CarryBook>, erased: &BTreeSet<UnitDigest>,
    ) -> Result<(State, Effects), Refusal> {
        let mut state = self.state.as_ref().clone();
        if let Cow::Owned(carries) = carries {
            state.carries = Arc::new(carries);
        }
        if let Some(time) = decided.head().time { state.end_shown_erased(time, erased); }
        state.time = decided.head().time;
        if !advance.is_empty() { Arc::make_mut(&mut state.epochs).advance(advance); }
        let mut effects = Effects::default();
        state.apply(self.id, decided, erased, &mut effects)?;
        Ok((state, effects))
    }

    /// Decides the reactions of `state` over the writes of `decided` and over the samples that its erase takes.
    fn react(
        &self, decided: &DecidedSubmit, state: &mut State, effects: &mut Effects, erased: &BTreeSet<UnitDigest>,
    ) -> Result<(), Refusal> {
        let position = decided.head().cut.through;
        let edits: Vec<_> = decided.arm.reactions.iter().cloned().map(Mutation::Reaction).collect();
        let selected = (!edits.is_empty()).then_some((decided.principal, edits.as_slice()));
        // The samples that this submit's erase takes, which no write of it names.
        let closed: BTreeSet<_> = effects.closed.iter().chain(&decided.arm.closed).copied().collect();
        let lost = if closed.is_empty() { BTreeSet::new() } else {
            self.history.values().flat_map(|entry| entry.erased_series(&closed)).collect()
        };
        state.apply_reactions(position, selected, &decided.writes, self, &mut effects.feed, erased, super::Taken::Own(&decided.writes),
                &ErasedAddresses::default(), &lost)
                .map_err(|error| Refusal::Reaction(Box::new(error)))?;
        Ok(())
    }

    /// Records the erase of `decided` in the ledger of the family. Answers the units that it closed.
    fn record_erase(
        &mut self, decided: &DecidedSubmit, state: &State, effects: &mut Effects, family: &mut purge::Family, erasures: &[[u8; 16]],
    ) -> Result<BTreeSet<UnitDigest>, Refusal> {
        let position = decided.head().cut.through;
        self.reflect_history(family).map_err(|_| Refusal::EvidenceUnavailable)?;
        effects.closed.extend(decided.arm.closed.iter().copied());
        self.masked_armings.extend(self.state.erased_armings(&effects.closed));
        let own_closed = std::mem::take(&mut effects.closed);
        let mut reached: BTreeSet<_> = self.state.tables.iter().filter(|(_, table)| table.holds_erased(&own_closed))
            .map(|(name, _)| name.clone()).collect();
        for entry in self.history.values() {
            effects.erased.record_series(entry, &own_closed);
            add_fed_series(&mut reached, entry, &own_closed);
            add_held_series(&mut reached, entry, &own_closed);
        }
        family.record(self.timed_cut(position.0, state), decided.arm.erase_requested, erasures, own_closed.clone(), reached, effects.held,
            std::mem::take(&mut effects.kept_totals), decided.arm.raised().purged(),
            decided.cover).map_err(|_| Refusal::EvidenceUnavailable)?;
        Ok(own_closed)
    }

    /// Publishes a staged decision with its receipt. Only the reaction edits can still refuse, before anything changes.
    pub(super) fn commit(
        &mut self, decided: &DecidedSubmit, mut state: State, mut effects: Effects, family: &mut purge::Family,
        erased: &BTreeSet<UnitDigest>,
    ) -> Result<(), Refusal> {
        let head = decided.head();
        let position = head.cut.through;
        let time = head.time.ok_or(Refusal::EvidenceUnavailable)?;
        state.generation_floors.join(&decided.arm.raised());
        state.custody_edep = decided_step::custody_edep_next(state.custody_edep, decided.cover, decided.stamps_state());
        if decided_step::should_apply_reactions(
            decided.branch().is_some(), decided.arm.reactions.is_empty(), state.reactions.is_empty(),
        ) {
            self.react(decided, &mut state, &mut effects, erased)?;
        }
        let erasures = decided.own_erasures();
        let own_closed = match erasures {
            Some(erasures) => self.record_erase(decided, &state, &mut effects, family, erasures)?,
            None => BTreeSet::new(),
        };
        self.publish(position.0, state, effects, &Step::Decided {
            receipt: &decided.receipt_key(), fingerprint: &decided.fingerprint, branch: decided.branch(),
        });
        let receipt = if decided.withheld {
            MemoryReceipt::Redacted { position }
        } else {
            MemoryReceipt::Comparable {
                commitment: self.local_head_digest(),
                fingerprint: decided.fingerprint, recorded: decided.recorded.clone(), units: decided.receipt_units(&own_closed),
                folded: decided.folded.clone(),
                since: family.erase_epoch(),
            }
        };
        self.receipts.insert(decided.receipt_key(), receipt);
        if erasures.is_some() { self.settle_issued(family, position, time); }
        Ok(())
    }
}

/// The units of the row or the sample that `write` stores or removes.
fn written_units(write: &Write) -> Option<Vec<UnitDigest>> {
    match write {
        Write::Put { row, .. } => Some(row.units.iter().map(|unit| UnitDigest::of(unit)).collect()),
        Write::Delete { units, .. } => Some(units.iter().map(|unit| UnitDigest::of(unit)).collect()),
        Write::InstantSeries(edit) => match &edit.op {
            rtdb_typed::instant::Op::Put(sample) => Some(sample.units.iter().map(|unit| UnitDigest::of(unit)).collect()),
            _ => None,
        },
        _ => None,
    }
}

/// Adds each table whose feed in `entry` holds a sample that `closed` erases.
fn add_fed_series(reached: &mut BTreeSet<TableName>, entry: &super::Entry, closed: &BTreeSet<UnitDigest>) {
    for event in entry.feed.iter() {
        if let ChangeAction::InstantSeries(edit) = &event.change.action
            && let rtdb_typed::instant::Op::Put(sample) = &edit.op
            && sample.is_erased(|unit| closed.contains(unit))
        {
            reached.insert(edit.table.clone());
        }
    }
}

/// Adds each table whose series in the state of `entry` holds a sample that `closed` erases.
fn add_held_series(reached: &mut BTreeSet<TableName>, entry: &super::Entry, closed: &BTreeSet<UnitDigest>) {
    for ((name, _, _), series) in &entry.state.instant_series {
        if series.values().any(|(_, sample)| sample.is_erased(|unit| closed.contains(unit))) {
            reached.insert(name.clone());
        }
    }
}

/// The history window that a record names by its two bounds. Bounds that no request can name are refused.
fn window_of((not_before, before): Window) -> Result<HistoryWindow> {
    HistoryWindow::from_bounds(not_before, before).ok().flatten().ok_or_else(invalid)
}

/// A record that ends a firing which this engine never made comes from the journal of an older build. That build woke no lane
/// for some erases, so its next firing had another name. Nothing is damaged, and the record is refused as another form.
fn older_wakes(refusal: Refusal) -> Refusal {
    match refusal {
        Refusal::Reaction(cause) if cause.is(&Kind::Conflict(rtdb_value::error::ConflictKind::ReactionFiringNotPending)) =>
            Refusal::Reaction(Box::new(super::snapshot::other_format(
                "a journal of an older build, which did not wake a reaction for every erase; take a checkpoint with that build before the upgrade",
                "a journal in which every erase wakes its reactions",
            ))),
        refusal => refusal,
    }
}

fn invalid() -> Anomaly {
    Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid record of a decided submission")
}
