//! Independently constructible transaction request, receipt, fence, and grant value types.
//!
//! This leaf layer sits below `family`, `ledger`, `time_window`, `publication`, `adapter`,
//! `request`, and `transact` so codecs, ledger admission, window checks, and adapter framing
//! construct and inspect transaction values without pulling in writer orchestration.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{
    meta::{CountRange, GroupedCount, IndexDefinition},
    persisted::ReadKey,
};
use rtdb_keys::claims::Claim;
use rtdb_typed::{
    fence::{FenceClaim, FenceId, FenceIncarnation, FenceNamespace, LineageStamp},
    filter::WitnessSelection,
    summary_witness::SummaryWitness,
};
use rtdb_value::{
    coord::{Cut as Basis, DatabaseId, TimedCut as Cut, Version as LogVersion},
    error::{Anomaly, Result},
    hash::Digest,
    id::{EntityId, TableRef},
    scope::ScopeTagColumn,
    logical::{LogicalType, TimeUnit},
    ordered::StructFields,
    timestamp::Timestamp,
    value::Value,
};
use sha2::{Digest as _, Sha256};

use crate::{
    errors::invalid_record,
    valid_time::ValidTime,
};

pub(crate) mod wakeup_layout;

pub use wakeup_layout::{LayoutRead, seal_layout_read};
pub(crate) use wakeup_layout::{LayoutWitness, open_layout_witness};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effects;
pub use effects::{CatalogEffect, Effects, RowEffect};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submission;
pub use submission::{AdapterSubmission, ClientAdmission, GuardedWrite, HeldCopiesAhead, Untyped};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod effect_use;
pub use effect_use::{Does, EffectUse};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod identity;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod slot_order;
pub use identity::TxKey;
pub(crate) use identity::matches_cut;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod receipt;
pub use receipt::Receipt;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod model_step;

/// What the speculative head asks the writer driver to do with one request.
#[derive(Debug)]
pub enum Decision {
    /// Reply now: a replayed receipt for an acknowledged key, or a validation answered at the
    /// durable head. Nothing is appended.
    Answer(Receipt),
    /// Non-terminal `not_before` refusal (`witnessed_lo < not_before`): writes nothing and
    /// receipts nothing; the caller retries under the same key after `retry_after`.
    NotYet { retry_after: std::time::Duration },
    /// Append `entry`, a transaction's metadata sections and batch, at `position`, in position order. Reply with the
    /// receipt that acknowledgement releases once `position` is durable.
    Append { position: u64, entry: rtdb_history::Entry },
    /// Prefetch these keys at the decision head and decide again.
    NeedReads(BTreeSet<ReadKey>),
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod granted;
pub use granted::GrantedTime;
pub(crate) use granted::{AssignedTime, FrameOrder, OrderFields, RecordOrder, Ungranted};

impl From<Ungranted> for Anomaly {
    fn from(refusal: Ungranted) -> Self {
        match refusal {
            Ungranted::Uncovered if model_step::ungranted_is_uncovered(true) => crate::errors::invalid_record(),
            Ungranted::Refused(reason) => crate::system_time::time_refusal(reason),
            Ungranted::Uncovered => crate::errors::invalid_record(),
        }
    }
}

impl From<Untyped> for Anomaly {
    fn from(_: Untyped) -> Self { invalid_record() }
}

/// The version and time one decision takes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Frame {
    pub position: LogVersion,
    pub time: Option<GrantedTime>,
    /// The lower time bound witnessed by the keepers for this decision.
    pub witnessed_lower: Option<Timestamp>,
    /// The upper time bound witnessed by the keepers for this decision: the ceiling an erase's time must be stamped at
    /// ([`crate::time_window::erase_stamp`]). In memory only; `None` where the decision was not granted at a witness.
    pub witnessed_upper: Option<Timestamp>,
    /// The keeper-witnessed instant used to weight this batch's census deltas.
    pub census_moment: Option<Timestamp>,
}

impl Frame {
    /// The frame of a decision that publishes at its own version.
    pub fn at(position: LogVersion) -> Self {
        Self { position, time: None, census_moment: None, witnessed_lower: None, witnessed_upper: None }
    }

    /// This frame with the time its grant assigned.
    pub fn granted(self, time: GrantedTime) -> Self {
        Self { time: Some(time), ..self }
    }

    /// The time of a decision at `head` that must be granted one.
    pub(crate) fn assigned_at(&self, head: rtdb_value::coord::TimedCut) -> Result<AssignedTime> {
        let grant = self.time.ok_or_else(crate::errors::invalid_record)?;
        Ok(GrantedTime::at_head(head, Timestamp::MIN, Some(grant))?)
    }

    /// Records the census moment for this batch.
    pub fn with_census_moment(self, census_moment: Timestamp) -> Self {
        Self { census_moment: Some(census_moment), ..self }
    }

    pub fn with_witnessed_lower(self, witnessed_lower: Timestamp) -> Self {
        Self { witnessed_lower: Some(witnessed_lower), ..self }
    }

    /// This frame with the upper bound of the keeper witness it was granted under.
    pub fn with_witnessed_upper(self, witnessed_upper: Timestamp) -> Self {
        Self { witnessed_upper: Some(witnessed_upper), ..self }
    }
}

pub(crate) fn order_error(message: &str) -> Anomaly {
    Anomaly::from_code(rtdb_fold_persisted::errors::TRANSACTION_ORDER, message)
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct FencePremises {
    pub claims: Vec<FenceClaim>,
    pub expected_incarnation: Option<FenceIncarnation>,
}

impl FencePremises {
    pub fn is_empty(&self) -> bool {
        model_step::fence_premises_empty(self.claims.len(), self.expected_incarnation.is_some())
    }
}

/// The owner's application of the home enrollment gate at the ordered predecessor.
#[derive(Clone, Copy, Debug)]
pub struct FenceGate {
    pub incarnation: FenceIncarnation,
    pub enrollment: FenceEnrollment,
}

#[derive(Clone, Copy, Debug)]
pub enum FenceEnrollment {
    Enrolled,
    Unenrolled,
    Pending(FenceId),
    Unavailable,
}

/// A pre-append cell authorization, scoped to one database, namespace and incarnation.
/// The object-store directory entries precede the linearizable lineage read.
#[derive(Clone, Debug)]
pub struct FenceAdmission {
    pub incarnation: FenceIncarnation,
    pub namespace: FenceNamespace,
    pub enrolled: BTreeSet<DatabaseId>,
    pub current_lineage: LineageStamp,
}

pub enum LiveWitness {
    Stable { expiry: Option<Timestamp> },
    /// `at` is the commit that invalidated the witness, or the judged cut where only the clock did.
    Invalidated { at: LogVersion },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Window {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
}

/// Guard evidence an ordered reader may open in one round.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum GuardRound {
    Selection,
    Arm(rtdb_typed::submit::Branch),
}

impl GuardRound {
    pub fn guards(self, submit: &rtdb_typed::submit::Submit) -> impl Iterator<Item = &rtdb_typed::submit::Guard> {
        let arm = match self {
            Self::Selection => None,
            Self::Arm(branch) => Some(branch),
        };
        submit.selection_guards().filter(move |_| arm.is_none())
            .chain(arm.into_iter().flat_map(move |branch| submit.arm_observations(branch)))
    }
}

/// The lowest cut whose held answers a writer still judges a guard with. The writer and every request that it opened share it,
/// so an answer that was opened before the floor passed its cut is refused too. Otherwise a repeat, whose answer is gone,
/// could be refused while an earlier send of the same request still commits.
///
/// It never falls. A new writer starts at none: it opens each answer against the stored floor, so it refuses what that one
/// passed. It may accept a cut that its predecessor refused before it stored the floor. The predecessor recorded nothing for
/// that refusal, and the answer still stands.
#[derive(Clone, Debug, Default)]
pub struct AnswerFloor(Arc<std::sync::atomic::AtomicU64>);

impl AnswerFloor {
    pub fn raise(&self, floor: u64) { self.0.fetch_max(floor, std::sync::atomic::Ordering::AcqRel); }

    /// Whether no guard may be judged any more with an answer of the cut `position`.
    pub fn passed(&self, position: u64) -> bool {
        model_step::answer_floor_passed(position, self.0.load(std::sync::atomic::Ordering::Acquire))
    }
}

#[derive(Clone, Debug)]
pub(crate) enum OpenedWitness {
    Derived(rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>),
    WakeupLayout(LayoutWitness),
}

#[derive(Clone, Copy, Debug)]
pub struct BindingRetirement {
    pub windows: rtdb_erase_ledger::retirement::RetirementWindows,
    pub retired_through: Option<Timestamp>,
}

fn reservation_refusal_tag(refusal: &rtdb_typed::reservation::Refusal) -> u8 {
    use rtdb_typed::reservation::Refusal;
    match refusal {
        Refusal::Disabled
        | Refusal::EmptyFootprint
        | Refusal::InvalidFootprint
        | Refusal::SequenceExhausted
        | Refusal::InvalidTicket
        | Refusal::Expired => 0,
        Refusal::StockExhausted(_) => 5,
        Refusal::Restored { .. } => 6,
        Refusal::Succeeded(_) => 7,
    }
}

fn static_reservation_refusal(refusal: rtdb_typed::reservation::Refusal) -> Anomaly {
    use rtdb_typed::reservation::Refusal;
    match refusal {
        Refusal::Disabled => Anomaly::from_code(crate::errors::RESERVATION_DISABLED, "The ordering owner takes no reservation"),
        Refusal::EmptyFootprint | Refusal::InvalidFootprint =>
            Anomaly::from_code(crate::errors::RESERVATION_FOOTPRINT, "The reservation's footprint cannot be held"),
        Refusal::SequenceExhausted => Anomaly::from_code(
            rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal).code(),
            "The reservation sequence is exhausted",
        ),
        Refusal::InvalidTicket => Anomaly::from_code(crate::errors::RESERVATION_INVALID, "The ordering owner holds no live turn for the ticket"),
        Refusal::Expired => Anomaly::from_code(crate::errors::RESERVATION_EXPIRED, "The reserved turn lapsed before its decision"),
        _ => Anomaly::from_code(crate::errors::RESERVATION_INVALID, "The ordering owner holds no live turn for the ticket"),
    }
}

fn reservation_stock_exhausted(exhaustion: rtdb_value::error::ReservationStockExhaustion) -> Anomaly {
    use rtdb_value::error::{ConflictKind, Kind, ReservationStock};
    let stock = if model_step::stock_exhausted_is_count(matches!(exhaustion.stock, ReservationStock::Count)) {
        "count"
    } else {
        "lease time"
    };
    Anomaly::from_code(
        Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)).code(),
        format!("The dedicated turn exceeds the database {stock} limit"),
    )
}

/// The refusal of the ordering owner's reservation `refusal` (SHARD-v2 R40, K1), as a typed error: a lapsed turn ends
/// `Expired` with no effect, and a full book reports the exhausted reservation stock.
pub fn reservation_refused(refusal: rtdb_typed::reservation::Refusal) -> Anomaly {
    use rtdb_typed::reservation::Refusal;
    match model_step::reservation_refusal_form(reservation_refusal_tag(&refusal)) {
        model_step::ReservationRefusalForm::StaticCode => static_reservation_refusal(refusal),
        model_step::ReservationRefusalForm::StockExhausted => match refusal {
            Refusal::StockExhausted(exhaustion) => reservation_stock_exhausted(exhaustion),
            other => static_reservation_refusal(other),
        },
        model_step::ReservationRefusalForm::Restored => match refusal {
            Refusal::Restored { database, fence } => reservation_restored(database, fence.marker, fence.cap, fence.cap_time),
            other => static_reservation_refusal(other),
        },
        model_step::ReservationRefusalForm::Succeeded => match refusal {
            Refusal::Succeeded(succession) => reservation_succeeded(succession),
            other => static_reservation_refusal(other),
        },
    }
}

/// A stale reservation cannot order a fresh keyed write and leaves the key's prior use unknown.
pub fn reservation_order_refusal(error: Anomaly) -> Anomaly {
    if error.is(&rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::CutUndone)) {
        error.with_prior_use_unknown()
    } else {
        error
    }
}

/// The refusal of a reservation ticket, turn or deciding conflict of `database` from an incarnation the in-place restore whose
/// marker is `marker`, at the cut `cap` (time `cap_time`), ended (SHARD-v2 R60 §3).
pub fn reservation_restored(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Anomaly {
    Anomaly::undone_by(
        crate::errors::RESERVATION_RESTORED, "The reservation belongs to an incarnation an in-place restore ended",
        database, marker, cap, cap_time,
    )
}

/// The refusal at the successor of a reservation ticket or deciding conflict of the database it succeeded (SHARD-v2 R60 §3).
pub fn reservation_succeeded(succession: rtdb_typed::reservation::Succession) -> Anomaly {
    let predecessor: String = succession.predecessor.iter().map(|byte| format!("{byte:02x}")).collect();
    Anomaly::undone_by(
        crate::errors::RESERVATION_SUCCEEDED, "The reservation belongs to a database a new database succeeded",
        succession.successor, succession.cut, succession.cut, succession.cut_time,
    )
    .with_context("predecessor", predecessor.into())
}

/// The answer to a submission deferred behind an earlier live reservation it yields to (SHARD-v2 R40): no effect is held, and
/// the submission is ordered again once that turn ends or at `until`, when it lapses.
pub fn reservation_deferred(until: Timestamp) -> Anomaly {
    Anomaly::from_code(crate::errors::RESERVATION_DEFERRED, "The submission yields to an earlier reservation's turn")
        .with_context("until-micros", until.0.into())
}

impl ClientAdmission {
    pub(crate) fn digest(&self) -> [u8; 32] {
        match self {
            Self::Payload(tag) => tag.commitment(),
            Self::Commitment(digest) => *digest,
        }
    }
}

/// The encoded evidence of one admitted write.
pub fn recorded_admission(admission: rtdb_domain::admission::WriteAdmission) -> Result<rtdb_format::event::EventAdmission> {
    rtdb_format::event::EventAdmission::from_encoded(&rtdb_wire::admission::encode_write_admission(&admission))
}

/// Bind a client admission commitment into a retry fingerprint.
pub fn bind_client_admission_fingerprint(base: Digest, tag: Option<Digest>) -> Digest {
    if !model_step::should_bind_fingerprint(tag.is_some()) { return base; }
    let Some(tag) = tag else { return base; };
    Sha256::new_with_prefix(b"rtdb.client-admission/fingerprint/v1\0")
        .chain_update(base).chain_update(tag).finalize().into()
}

/// Bind the client cover without changing the fingerprint of an unstamped order.
pub fn bind_custody_edep_fingerprint(base: Digest, cover: Option<u64>) -> Digest {
    if !model_step::should_bind_fingerprint(cover.is_some()) { return base; }
    let Some(cover) = cover else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/custody-edep\0")
        .chain_update(base).chain_update(cover.to_be_bytes()).finalize().into()
}

/// The firing gate's definite verdict on a gated typed Submit: a source the arm consumes is no longer authorized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiringRefusal {
    pub retirements: Option<rtdb_fold_persisted::history::WakeupRetirements>,
}

/// The recorded, definite refusal of a firing some of whose sources retired: the client re-evaluates the rest.
pub fn firing_sources_retired() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired).code(),
        "A source of the wakeup firing is no longer authorized; re-evaluate the remaining sources",
    )
}

impl GuardedWrite {
    /// Records the admitting Permit's provenance, with this request's client tag, as the evidence the writer commits
    /// with each application event. A client tag is never committed without the provenance of the Permit that
    /// admitted its write.
    pub fn with_permit_provenance(mut self, provenance: Option<rtdb_domain::admission::PermitProvenance>) -> Result<Self> {
        self.write_admission = submission::evidence(provenance, self.client_admission_tag.clone())?
            .map(|(provenance, client_tag)| recorded_admission(rtdb_domain::admission::WriteAdmission { provenance, client_tag }))
            .transpose()?;
        Ok(self)
    }

    pub(crate) fn require_wakeup_admission(&self) -> Result<()> {
        if let Some(adapter) = &self.adapter {
            adapter.submit.require_wakeup_admission(adapter.publication_manifest.is_some())?;
        }
        Ok(())
    }

    pub fn fence_read_count(&self) -> Option<(FenceNamespace, u64)> {
        Some((self.fence_namespace()?, self.adapter.as_ref()?.fence_read_count?))
    }

    /// Binds the authenticated stable actor that owns the submission's named lineage and the counters it adds to. A
    /// submission with neither keeps no actor, so its canonical bytes are unchanged.
    pub fn with_fence_actor(mut self, actor: Option<rtdb_typed::fence::FenceActor>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.fence_actor = actor.filter(|_| model_step::retain_fence_actor(true, adapter.submit.needs_actor()));
        }
        self
    }

    /// The lineage every fence write of the submission acts in: its bound actor's lineage of the submitted name.
    /// A request supplies only the name; without a bound actor there is no lineage.
    pub fn fence_namespace(&self) -> Option<FenceNamespace> {
        let adapter = self.adapter.as_ref()?;
        adapter.submit.fence_namespace(adapter.fence_actor?)
    }

    /// Whether deciding this request can record an erasure: an erase in either branch, or a typed submission that erases
    /// units. Such a request is decided only at a keeper-witnessed grant, where its time is stamped at the witness
    /// ceiling ([`crate::time_window::erase_stamp`]).
    pub fn uses_erasure(&self) -> bool {
        self.effect_use().erases || self.adapter_submit().is_some_and(|(_, submit)| submit.erases())
    }

    /// What the effects of both branches do. A typed submission names its own.
    pub fn effect_use(&self) -> EffectUse { self.then.used().and(self.otherwise.used()) }

    pub fn settle_publication(self, edit: rtdb_fold_persisted::history::StagingRootEdit) -> Result<Self> {
        let (next, held) = (edit.next.charged_bytes(), edit.predecessor.charged_bytes());
        Ok(self.releasing(edit, next, held)?)
    }

    pub fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> {
        self.adapter.as_ref()?.binding_adoption.as_deref()
    }

    /// The closed units that this write looked up.
    pub fn looked_up(&self) -> Option<&Arc<rtdb_erase_ledger::looked_up::OwnAnswers>> { self.adapter.as_ref()?.looked_up.as_ref() }

    pub fn with_hold_family(mut self, versions: Vec<rtdb_typed::submit::FamilyHoldVersion>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.hold_family = Some(versions.into());
        }
        self
    }

    /// This request with copies `ahead` of it. `copied` says of each version of [`Self::hold_family`], in order, whether its
    /// copies are among them. A planned one is a request of the writer's own, so it marks no exchange as appended.
    pub fn with_held_copies(mut self, ahead: HeldCopiesAhead, copied: &[bool]) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.held_copies = Some(ahead);
            if model_step::planned_copies_clear_append(ahead == HeldCopiesAhead::Planned) { adapter.append = Default::default(); }
            if let Some(versions) = &mut adapter.hold_family {
                for (version, _) in Arc::make_mut(versions).iter_mut().zip(copied).filter(|(_, copied)| model_step::copy_presence_promoted(**copied)) {
                    version.presence = rtdb_typed::submit::CopyPresence::Present;
                }
            }
        }
        self
    }

    /// Whether a guard of this request reads the held copies. Copies that went ahead of it would fail that guard each time.
    pub fn guards_held_copies(&self) -> bool {
        let Some(adapter) = &self.adapter else { return false };
        let (guard_reads, answer_reads, witness_reads) = adapter_reads_retention_hold(adapter);
        model_step::guards_held_copies_decision(true, guard_reads, answer_reads, witness_reads)
    }

    pub fn hold_family(&self) -> Option<&[rtdb_typed::submit::FamilyHoldVersion]> {
        self.adapter.as_ref()?.hold_family.as_deref()
    }

    pub fn hold_units(&self) -> Option<BTreeSet<Vec<u8>>> {
        let (_, submit) = self.adapter_submit()?;
        let mut holds = submit.all_ops().filter_map(|op| match op {
            rtdb_typed::submit::Mutation::Erase(erase) if erase.hold.is_some() => Some(&erase.units),
            _ => None,
        }).peekable();
        holds.peek()?;
        Some(holds.flatten().cloned().collect())
    }

    /// Marks the exchange that carries this request: an append candidate of its write exists.
    pub fn decide_append(&self) {
        if let Some(adapter) = &self.adapter {
            adapter.append.decide();
        }
    }

    /// Whether the caller may make the fence writes of the request ([`rtdb_typed::submit::Submit::admits_fence_writes`]).
    pub fn admits_fence_writes(&self) -> bool {
        model_step::fence_writes_admitted(
            self.adapter.is_some(),
            self.adapter.as_ref().is_some_and(|adapter| adapter.submit.admits_fence_writes(&adapter.visibility)),
        )
    }

    /// The reader scope the request's decision reads under, `None` for a request with no adapter submission.
    pub fn read_scope(&self) -> Option<&rtdb_value::scope::ScopeFilter> {
        self.adapter.as_ref().map(|adapter| adapter.visibility.read_scope())
    }

    /// The reservation turn the decision is ordered by, `None` for a request without a typed submission.
    pub fn turn(&self) -> Option<&rtdb_typed::reservation::Turn> {
        self.adapter.as_ref().map(|adapter| &adapter.turn)
    }

    /// The ticket held by this submission, when it has a dedicated attempt.
    pub fn ticket(&self) -> Option<&rtdb_typed::reservation::Ticket> {
        self.turn()?.attempt.as_ref()
    }

    /// Whether authority must accompany this request to a decision that evaluates user-supplied conditions.
    pub fn owner_counter_settlement(&self) -> Option<&rtdb_typed::owner_counter::Settlement> {
        self.adapter_submit()?.1.owner_counter_settlement()
    }

    pub fn reads_for_decision(&self) -> bool {
        let adapter_reads = self.adapter.as_ref().is_some_and(adapter_needs_reads);
        let if_absent_put = branch_has_if_absent_put(&self.then, &self.otherwise);
        model_step::write_reads_for_decision(!self.guards.is_empty(), !self.requires.is_empty(), adapter_reads, if_absent_put)
    }

    pub fn client_admission_digest(&self) -> Option<[u8; 32]> {
        self.client_admission_tag.as_ref().map(ClientAdmission::digest)
    }

    pub(crate) fn client_admission_payload_bytes(&self) -> usize {
        let (is_payload, len) = match &self.client_admission_tag {
            Some(ClientAdmission::Payload(tag)) => (true, tag.payload().len()),
            _ => (false, 0),
        };
        model_step::client_admission_payload_len(is_payload, len)
    }

    pub fn claims(&self) -> impl Iterator<Item = &Claim> {
        self.requires.iter().chain(&self.guards).filter_map(|guard| match guard {
            Guard::Unchanged(claim) => Some(claim),
            _ => None,
        })
    }

    /// The horizon its key carries, past which neither this request nor a retry of it is admitted.
    pub fn retry_horizon(&self) -> Option<Timestamp> { self.key.horizon() }

    /// The tables the request's `then` branch declares or writes rows into: those whose level-0 backlog weighs on its
    /// admission.
    pub fn tables(&self) -> BTreeSet<TableRef> {
        self.then.tables().cloned()
            .chain(self.adapter_submit().into_iter().flat_map(|(_, submit)| submit.tables().into_iter().map(|table| table.table_ref())))
            .collect()
    }
}

#[derive(Clone, Debug)]
pub enum Guard {
    Unchanged(Claim),
    Version {
        table: TableRef,
        id: EntityId,
        valid_at: Option<Timestamp>,
        expect: Version,
    },
    CountAtMost { range: CountRange, when: When },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Version { Absent, Present, Written(Basis) }

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum When { Before, After }

#[derive(Clone, Debug)]
pub enum Cell { Value(Value), TxTime, TxBasis }

impl Cell {
    pub(crate) fn resolve(&self, cut: Cut) -> Value {
        match (model_step::cell_resolution_kind(matches!(self, Self::Value(_)), matches!(self, Self::TxTime)), self) {
            (model_step::CellKind::Literal, Self::Value(value)) => value.clone(),
            (model_step::CellKind::TxTime, _) => Value::instant(cut.system_time.0, TimeUnit::Microsecond, "UTC"),
            _ => Value::Binary(cut.basis.to_bytes().to_vec()),
        }
    }
}

fn witness_reads_retention_hold(opened: &OpenedWitness) -> bool {
    match opened {
        OpenedWitness::Derived(witness) => {
            witness.selection().table.is_retention_hold()
                || witness.footprint().memberships().any(|membership| membership.section.table.is_retention_hold())
        }
        OpenedWitness::WakeupLayout(_) => false,
    }
}

fn adapter_reads_retention_hold(adapter: &AdapterSubmission) -> (bool, bool, bool) {
    let guard_reads = adapter.submit.all_guards()
        .filter_map(rtdb_typed::submit::Guard::predicate)
        .any(|predicate| predicate.table.is_retention_hold());
    let answer_reads = adapter.answers.values().flatten().any(|answer| answer.witness().selection().table.is_retention_hold());
    let witness_reads = adapter.witnesses.values().flatten().any(witness_reads_retention_hold);
    (guard_reads, answer_reads, witness_reads)
}

fn adapter_needs_reads(adapter: &AdapterSubmission) -> bool {
    let require_unique_op = adapter.submit.all_ops()
        .any(|op| matches!(op, rtdb_typed::submit::Mutation::RequireUnique(_)));
    model_step::adapter_reads_for_decision(
        !adapter.submit.unique_conditions().is_empty(),
        adapter.submit.fit_condition().is_some(),
        adapter.submit.scoped_unique().is_some(),
        require_unique_op,
    )
}

fn branch_has_if_absent_put(then: &Effects, otherwise: &Effects) -> bool {
    [then, otherwise].into_iter()
        .flat_map(|branch| &branch.rows)
        .any(|effect| matches!(effect, RowEffect::Put { if_absent: true, .. }))
}

#[derive(Clone, Debug)]
pub struct Row {
    pub id: EntityId,
    pub valid: Option<ValidTime>,
    /// Its canonical bytes carry these in name order.
    pub cells: StructFields<Cell>,
}

impl Effects {
    /// The tables the branch declares or writes rows into, catalog effects' first.
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.catalog.iter().map(CatalogEffect::table).chain(self.rows.iter().map(RowEffect::table))
    }
}

/// Several branches as one: their catalog effects, then their row effects, each in the order given.
impl FromIterator<Effects> for Effects {
    fn from_iter<I: IntoIterator<Item = Effects>>(branches: I) -> Self {
        branches.into_iter().fold(Self::default(), |mut joined, branch| {
            joined.catalog.extend(branch.catalog);
            joined.rows.extend(branch.rows);
            joined
        })
    }
}

impl From<RowEffect> for Effects {
    fn from(effect: RowEffect) -> Self { Self::rows(vec![effect]) }
}

impl From<CatalogEffect> for Effects {
    fn from(effect: CatalogEffect) -> Self { Self::catalog(vec![effect]) }
}

impl From<Vec<RowEffect>> for Effects {
    fn from(rows: Vec<RowEffect>) -> Self { Self::rows(rows) }
}

impl From<Vec<CatalogEffect>> for Effects {
    fn from(catalog: Vec<CatalogEffect>) -> Self { Self::catalog(catalog) }
}

/// A row of a placed table named by its `_id` and the locality value whose place keys it.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct PlacedEntity {
    pub id: EntityId,
    pub locality: EntityId,
}

/// One side-index declaration submitted to the writer; the writer stamps the declaring transaction's
/// position as [`rtdb_format::derived::IndexDeclaration::generation`] when committed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SideIndexDeclaration {
    pub name: String,
    pub kind: rtdb_format::derived::KindId,
    pub columns: Vec<String>,
    pub partition_columns: Vec<String>,
    pub spec: Vec<u8>,
    pub prepare: Option<rtdb_index::lifecycle::StageLease>,
}

#[derive(Clone, Debug)]
pub enum Declaration {
    Schema(StructFields<LogicalType>),
    Index(IndexDefinition),
    SideIndex(SideIndexDeclaration),
    Ttl(Option<u64>),
    Constraint { name: String, range: Option<CountRange> },
    GroupedConstraint { name: String, rule: GroupedCount },
    Drop,
    Visibility(ScopeTagColumn),
    SingleScopePerTx,
    /// Lets the adapter's erase action name the table.
    Erasable,
    /// Declares whether the table admits archive history reads (`Archive`) or only current reads (`Current`).
    History(rtdb_fold_persisted::meta::HistoryAccess),
    /// Removes the table's ordered or side index of that name.
    DropIndex(String),
    /// Fixes the table's placement class (SHARD-v1 §7).
    Place(rtdb_value::id::PlacementClass),
}
