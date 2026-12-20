//! Independently constructible transaction request, receipt, fence, and grant value types.
//!
//! This leaf layer sits below `family`, `ledger`, `time_window`, `publication`, `adapter`,
//! `request`, and `transact` so codecs, ledger admission, window checks, and adapter framing
//! construct and inspect transaction values without pulling in writer orchestration.

use std::{collections::BTreeSet, sync::Arc};

use rtdb_fold_persisted::{
    history::DbHead,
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
    admission::ClientAdmissionTag,
    coord::{Cut as Basis, DatabaseId, TimedCut as Cut, Version as LogVersion},
    error::{Anomaly, Result},
    hash::Digest,
    id::{EntityId, Place, TableRef},
    labels::{DecisionVisibility, Visibility},
    logical::{LogicalType, TimeUnit},
    ordered::StructFields,
    retry_identity::RetryIdentity,
    timestamp::Timestamp,
    value::Value,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};

use crate::{
    errors::invalid_record,
    transaction_api::settlement::Outcome,
    valid_time::ValidTime,
};

pub(crate) mod reaction_layout;
pub(crate) mod unique_claims;

pub use reaction_layout::{LayoutRead, seal_layout_read};
pub(crate) use reaction_layout::{LayoutWitness, open_layout_witness};
pub use unique_claims::{UniqueClaim, UniqueClaims};

/// A transaction's identity: its receipt namespace (scoped transacts) and typed retry identity.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct TxKey {
    pub namespace: Option<[u8; 32]>,
    pub key: RetryIdentity,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub key: RetryIdentity,
    pub basis: Basis,
    pub system_time: Timestamp,
    pub outcome: Outcome,
    pub replayed: bool,
    #[serde(default)]
    pub erasure: Option<Timestamp>,
    /// An adapter submission's outcome beyond its cut; its record restores it from the submit frame it carries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub adapter: Option<rtdb_typed::submit::Evidence>,
    /// Request-local evidence of the common guard that refused an adapter submission.
    #[serde(skip)]
    pub reservation_guard: Option<rtdb_typed::submit::Guard>,
    /// An opaque critical extension carried by the receipt and its retained copies.
    #[serde(skip)]
    pub extension: Option<Vec<u8>>,
    /// The deadlines ended by this ordinary or internal transaction's removal effects.
    #[serde(default)]
    pub cancelled_deadlines: Vec<rtdb_typed::submit::CancelledDeadline>,
    /// The admission evidence the writer committed with this decision's application events, released with the receipt
    /// of the write that committed them. Its record carries it in the entry's owner section, not in the receipt row.
    #[serde(skip)]
    pub admission: Option<rtdb_format::event::EventAdmission>,
}

impl Receipt {
    pub(crate) fn original_at(&self, database: [u8; 16], position: u64) -> bool {
        !self.replayed && self.basis == Basis::new(database, position)
    }
}

/// Whether `receipt` is a recorded refusal of a total bound (SHARD-v2 R65): terminal and typed, it has a receipt share and no effects.
pub fn recorded_total_bound_refusal(receipt: &Receipt) -> bool {
    matches!(&receipt.adapter, Some(rtdb_typed::submit::Evidence::Refused(cause)) if cause.bound_denial().is_some())
}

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

/// The inputs the sequencer used to assign a decision time.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct GrantedTime {
    pub predecessor: Option<Timestamp>,
    pub request: crate::system_time::TimeReq,
    pub lead: Option<u64>,
}

impl GrantedTime {
    pub fn assigned(self) -> std::result::Result<Timestamp, crate::system_time::TimeRefusal> {
        crate::system_time::assign(self.lead, self.predecessor.map(|time| time.0), self.request).map(Timestamp)
    }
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
        self.claims.is_empty() && self.expected_incarnation.is_none()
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

/// A capacity reservation for an all-owner grant, issued at home outside the ordered queues.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SpanGrant {
    pub principal: [u8; 32],
    pub ticket: u64,
}

#[derive(Clone, Copy, Debug)]
pub(crate) enum Span {
    Requested,
    Admitted(u64),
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

#[derive(Clone, Debug)]
pub(crate) enum OpenedWitness {
    Derived(rtdb_index_witness::witness::WitnessEvidence<WitnessSelection, SummaryWitness>),
    ReactionLayout(LayoutWitness),
}

/// An `rtdb.data.v1` typed-table submission carried as its own typed arm on [`GuardedWrite`],
/// separate from ordinary row/catalog operations.
#[derive(Clone, Debug)]
pub struct AdapterSubmission {
    pub principal: [u8; 32],
    pub(crate) span: Option<Span>,
    pub submit: rtdb_typed::submit::Submit,
    pub(crate) custody_edep: Option<u64>,
    /// Request-local authority for generation key wrapping at the ordered moment.
    pub(crate) generation_lease: Option<rtdb_typed::generation_floor::GenerationLease>,
    pub(crate) fences: FencePremises,
    /// Ordered enrollment evidence supplied by an owner of a placed database.
    pub(crate) fence_gate: Option<FenceGate>,
    pub(crate) fence_admission: Option<FenceAdmission>,
    pub(crate) fence_read_count: Option<u64>,
    /// The authenticated stable actor whose lineage `submit.fence_lineage` names, present exactly with that name.
    /// It travels in the canonical request beside the name, never in the submitted message.
    pub(crate) fence_actor: Option<rtdb_typed::fence::FenceActor>,
    pub(crate) work: Option<rtdb_typed::submit::SubmitWork>,
    /// The exact ordered parts of a publication, when it is this submission's source.
    pub(crate) publication_manifest: Option<[u8; 32]>,
    /// The caller's exact terminal operation, comparable after the staged bytes are released.
    pub(crate) publication_intent: Option<[u8; 32]>,
    /// Ordered storage transition prepared by the writer for publication. Its acknowledged value is transaction metadata.
    pub(crate) publication_settlement: Option<rtdb_fold_persisted::history::StagingRootEdit>,
    /// Earliest authenticated deadline of the staged legs, separate from the caller's history window.
    pub(crate) publication_live_until: Option<Timestamp>,
    /// Validated prefixes opened from the manifest's authenticated staged-part leaves.
    pub(crate) staged_unchanged: std::collections::BTreeMap<(rtdb_typed::filter::Predicate, u64), (u64, [u8; 32])>,
    pub(crate) staged_absent: std::collections::BTreeMap<rtdb_typed::filter::Predicate, (u64, [u8; 32])>,
    /// Request-local authority, excluded from its canonical bytes.
    pub(crate) visibility: DecisionVisibility,
    /// Opened by the writer's token key port. Canonical request bytes contain
    /// the received seals and exclude this request-local evidence.
    pub(crate) witnesses: std::collections::BTreeMap<Vec<u8>, Result<OpenedWitness>>,
    pub(crate) answers: std::collections::BTreeMap<(Vec<u8>, [u8; 32]), Result<rtdb_typed::recorded_answer::RecordedAnswer>>,
    /// Witnessed guards already judged over every owner's part at the ordered predecessor (SHARD-v2 R43), which the
    /// decision takes in place of evaluating the witness at its own head. Request-local, excluded from canonical bytes.
    pub(crate) owner_judgments: std::collections::BTreeMap<Vec<u8>, OwnerJudgment>,
    /// Each indexed Absent or Unchanged guard of a placed database, keyed by its predicate and basis, as the shard writer selected
    /// it over every registry and data-cell owner at the ordered predecessor (SHARD-v2 R43): the deduplicated destinations and
    /// the registry's first change since the basis. Request-local, excluded from canonical bytes. Empty at N = 1, where the
    /// decision selects at its own head.
    pub(crate) owner_indexed_guards: std::collections::BTreeMap<
        (rtdb_typed::filter::Predicate, Option<LogVersion>),
        std::result::Result<rtdb_typed::submit::IndexedGuardSelection, rtdb_typed::submit::IndexedGuardError>,
    >,
    /// The signed kept-count partials of every owner of a placed database at the ordered predecessor (SHARD-v2 R38, R45), which
    /// an answer guard's exact re-evaluation sums in place of the deciding head's own partial. Request-local, excluded from
    /// canonical bytes. `None` at N = 1: the head's partial is the whole.
    pub(crate) owner_kept: Option<OwnerKeptPartials>,
    /// The caller's optional attempt and standing at the ordering authority.
    /// This request-local admission is outside the canonical transaction bytes. The default denotes a public writer.
    pub(crate) turn: rtdb_typed::reservation::Turn,
    /// Every owner's exact unique-key claims at the ordered predecessor (SHARD-v2 R45), which a unique condition over a
    /// placed table is judged over. Request-local, excluded from canonical bytes. `None` at N = 1: the head holds every claim.
    pub(crate) unique_claims: Option<UniqueClaims>,
    /// Monotone lifecycle evidence observed by the writer, excluded from canonical request bytes.
    pub(crate) closed_ancestors: bool,
    /// The configured and durable policy extrema read by the deciding database, outside canonical request bytes.
    pub(crate) binding_retirement: Option<BindingRetirement>,
    pub(crate) binding_adoption: Option<Arc<rtdb_typed::erase::binding::AdoptionEvidence>>,
    /// A complete family hold cut, prepared by the ordered writer and excluded from canonical bytes.
    pub(crate) hold_family: Option<Arc<[rtdb_typed::submit::FamilyHoldVersion]>>,
}

#[derive(Clone, Copy, Debug)]
pub struct BindingRetirement {
    pub windows: rtdb_erase_ledger::retirement::RetirementWindows,
    pub retired_through: Option<Timestamp>,
}

/// What the owners of a placed database judged of one witnessed guard at the decision's ordered predecessor: the first
/// version that changed what the witness read, or that it cannot be judged there (SHARD-v2 R43).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OwnerJudgment {
    /// Some owner's evidence is missing, retired or not the witness's: the guard refuses as an invalid read witness.
    Invalid,
    /// Every owner's part was merged and judged once: the first conflicting version, and the earliest row expiry observed.
    Checked { first: Option<LogVersion>, expiry: Option<Timestamp> },
}

/// Every owner's signed kept-count partials at one pinned predecessor (SHARD-v2 R57 §3.1, R38, R45): the residue of an erased,
/// expired place is the sum of the partials of every owner it had at the cut, never the deciding head's alone. The shard writer
/// that collected the owners' heads at the decision's predecessor supplies it with an answer guard's judgment.
pub trait OwnerKept: Send + Sync {
    /// The places of `section` some owner holds a kept count of at or before `through`, each listed once.
    fn places(&self, section: &rtdb_index::section::SectionKey, through: (Timestamp, u64)) -> Vec<Vec<u8>>;
    /// The kept counts of `place` at or before `through`, by admission time, summed over the owners of the place.
    /// Refused where the owners of the place at the pinned predecessor cannot be named: a partial is never left out.
    fn timeline(&self, section: &rtdb_index::section::SectionKey, place: &[u8], through: (Timestamp, u64)) -> Result<Vec<(Timestamp, u64)>>;
    /// The grouped residue under the ordered `prefix` of `place` (its place and group fields) of `section` at `cut`, admitted
    /// before `valid_until`, summed over the owners of the place at the pinned predecessor before any overflow applies
    /// (SHARD-v2 R44, R57 §3.1). Refused where the owners of the place cannot be named: a partial is never left out.
    fn grouped(
        &self, section: &rtdb_index::section::SectionKey, place: &[u8], prefix: &[u8], cut: Cut,
        valid_until: Timestamp, width: usize,
    ) -> Result<rtdb_index::section::WideSummary>;
    /// Every owner, at the pinned predecessor, of any one of `places` of `table` (SHARD-v2 R38).
    fn answer_owners(&self, table: &TableRef, places: &BTreeSet<Vec<u8>>) -> Result<Option<Vec<AnswerOwner>>>;
}

/// The refusal of the ordering owner's reservation `refusal` (SHARD-v2 R40, K1), as a typed error: a lapsed turn ends
/// `Expired` with no effect, and a full book reports the exhausted reservation stock.
pub fn reservation_refused(refusal: rtdb_typed::reservation::Refusal) -> Anomaly {
    use rtdb_typed::reservation::Refusal;
    match refusal {
        Refusal::Disabled => Anomaly::from_code(crate::errors::RESERVATION_DISABLED, "The ordering owner takes no reservation"),
        Refusal::EmptyFootprint | Refusal::InvalidFootprint =>
            Anomaly::from_code(crate::errors::RESERVATION_FOOTPRINT, "The reservation's footprint cannot be held"),
        Refusal::StockExhausted(exhaustion) => {
            use rtdb_value::error::{ConflictKind, Kind, ReservationStock};

            let stock = match exhaustion.stock {
                ReservationStock::Count => "count",
                ReservationStock::LeaseTime => "lease time",
            };
            Anomaly::from_code(
                Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)).code(),
                format!("The dedicated turn exceeds the database {stock} limit"),
            )
        }
        Refusal::SequenceExhausted => Anomaly::from_code(
            rtdb_value::error::Kind::Fault(rtdb_value::error::FaultKind::Internal).code(),
            "The reservation sequence is exhausted",
        ),
        Refusal::InvalidTicket => Anomaly::from_code(crate::errors::RESERVATION_INVALID, "The ordering owner holds no live turn for the ticket"),
        Refusal::Expired => Anomaly::from_code(crate::errors::RESERVATION_EXPIRED, "The reserved turn lapsed before its decision"),
        Refusal::Restored { database, fence } => reservation_restored(database, fence.marker, fence.cap, fence.cap_time),
        Refusal::Succeeded(succession) => reservation_succeeded(succession),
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

/// What a signed answer's replay reads of one owner of a placed database at the pinned predecessor (SHARD-v2 R38).
#[derive(Clone)]
pub struct AnswerOwner {
    pub shard: u32,
    pub head: rtdb_fold_persisted::head::HeadState,
    /// Whether the owner holds cells of the place at the pin.
    pub owns: Arc<dyn Fn(&[u8]) -> Result<bool> + Send + Sync>,
    /// Whether the owner holds the place's anchor cell at the pin.
    pub anchors: Arc<dyn Fn(&[u8]) -> Result<bool> + Send + Sync>,
}

impl std::fmt::Debug for AnswerOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(formatter, "AnswerOwner({:?})", self.shard) }
}

/// A shared [`OwnerKept`].
#[derive(Clone)]
pub struct OwnerKeptPartials(pub Arc<dyn OwnerKept>);

impl std::fmt::Debug for OwnerKeptPartials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("OwnerKeptPartials(..)") }
}

/// The kernel's guarded write (pass E): guards judged at the order point, then the `then` [`Effects`] when they hold
/// and the `otherwise` [`Effects`] when they do not, under the request's key, window and requirements.
/// Its canonical bytes are the tx outcome family's `rtdb.tx.GuardedWrite` message, key first.
#[derive(Clone, Debug)]
pub struct GuardedWrite {
    pub key: RetryIdentity,
    /// Its canonical bytes carry these ascending and distinct.
    pub require: Vec<String>,
    pub window: Window,
    pub guards: Vec<Guard>,
    /// What the write applies when every guard holds.
    pub then: Effects,
    /// What the write applies when a guard fails.
    pub otherwise: Effects,
    pub requires: Vec<Guard>,
    pub adapter: Option<AdapterSubmission>,
    /// The fingerprint a session write is decided under, which its canonical bytes leave out.
    pub request_digest: Option<[u8; 32]>,
    /// What admitting it reserved, which its canonical bytes leave out.
    pub request_memory: Option<Arc<rtdb_budget::memory::MemoryReservation>>,
    /// A client-owned payload that enters the canonical intent and itself grants no authority.
    pub client_admission_tag: Option<ClientAdmission>,
    /// The admitting Permit's provenance with this request's client tag, as the writer commits it with each application
    /// event ([`Self::with_permit_provenance`]). The canonical bytes leave it out: a retry never regenerates it.
    pub write_admission: Option<rtdb_format::event::EventAdmission>,
    /// The place the request's receipt is anchored at (SHARD-v1 §11 F8), `Home` unless it names one. Its canonical
    /// encoding carries an anchor place ahead of the payload, so a home request keeps its bytes.
    pub anchor: Place,
}

/// A live client payload, or the commitment available from historical canonical bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientAdmission {
    Payload(ClientAdmissionTag),
    Commitment([u8; 32]),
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
    let Some(tag) = tag else { return base; };
    Sha256::new_with_prefix(b"rtdb.client-admission/fingerprint/v1\0")
        .chain_update(base).chain_update(tag).finalize().into()
}

/// Bind the client cover without changing the fingerprint of an unstamped order.
pub fn bind_custody_edep_fingerprint(base: Digest, cover: Option<u64>) -> Digest {
    let Some(cover) = cover else { return base; };
    Sha256::new_with_prefix(b"rtdb.data.v1/custody-edep\0")
        .chain_update(base).chain_update(cover.to_be_bytes()).finalize().into()
}

/// The firing gate's definite verdict on a gated typed Submit: a source the arm consumes is no longer authorized.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiringRefusal {
    pub retirements: Option<rtdb_fold_persisted::history::ReactionRetirements>,
}

/// The recorded, definite refusal of a firing some of whose sources retired: the client re-evaluates the rest.
pub fn firing_sources_retired() -> Anomaly {
    Anomaly::from_code(
        rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired).code(),
        "A source of the reaction firing is no longer authorized; re-evaluate the remaining sources",
    )
}

impl GuardedWrite {
    pub fn with_client_admission_tag(mut self, tag: Option<ClientAdmissionTag>) -> Self {
        self.client_admission_tag = tag.map(ClientAdmission::Payload);
        self
    }

    /// Records the admitting Permit's provenance, with this request's client tag, as the evidence the writer commits
    /// with each application event. A client tag is never committed without the provenance of the Permit that
    /// admitted its write.
    pub fn with_permit_provenance(mut self, provenance: Option<rtdb_domain::admission::PermitProvenance>) -> Result<Self> {
        let client_tag = match &self.client_admission_tag {
            None => None,
            Some(ClientAdmission::Payload(tag)) => Some(tag.clone()),
            Some(ClientAdmission::Commitment(_)) => return Err(invalid_record()),
        };
        self.write_admission = match provenance {
            Some(provenance) => Some(recorded_admission(rtdb_domain::admission::WriteAdmission { provenance, client_tag })?),
            None if client_tag.is_some() => return Err(invalid_record()),
            None => None,
        };
        Ok(self)
    }

    pub fn with_generation_lease(mut self, lease: Option<rtdb_typed::generation_floor::GenerationLease>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.generation_lease = lease;
        }
        self
    }

    pub fn has_generation_lease(&self) -> bool {
        self.adapter.as_ref().is_some_and(|adapter| adapter.generation_lease.is_some())
    }

    pub(crate) fn require_reaction_admission(&self) -> Result<()> {
        if let Some(adapter) = &self.adapter {
            adapter.submit.require_reaction_admission(adapter.publication_manifest.is_some())?;
        }
        Ok(())
    }

    /// Bind an admitted structured stamp to a typed decision and its canonical retries.
    pub fn with_custody_edep(mut self, cover: Option<u64>) -> Result<Self> {
        let adapter = self.adapter.as_mut().ok_or_else(invalid_record)?;
        adapter.custody_edep = cover;
        Ok(self)
    }

    pub fn with_fence_premises(mut self, fences: FencePremises) -> Result<Self> {
        let adapter = self.adapter.as_mut().ok_or_else(invalid_record)?;
        adapter.fences = fences;
        Ok(self)
    }

    pub fn with_fence_gate(mut self, gate: FenceGate) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.fence_gate = Some(gate);
        Ok(self)
    }

    pub fn with_fence_admission(mut self, admission: FenceAdmission) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.fence_admission = Some(admission);
        Ok(self)
    }

    pub fn with_fence_read_count(mut self, count: u64) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.fence_read_count = Some(count);
        Ok(self)
    }

    pub fn fence_read_count(&self) -> Option<(FenceNamespace, u64)> {
        Some((self.fence_namespace()?, self.adapter.as_ref()?.fence_read_count?))
    }

    /// Binds the authenticated stable actor that owns the submission's named lineage. A submission without a
    /// lineage name keeps no actor, so its canonical bytes are unchanged.
    pub fn with_fence_actor(mut self, actor: Option<rtdb_typed::fence::FenceActor>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.fence_actor = actor.filter(|_| adapter.submit.fence_lineage.is_some());
        }
        self
    }

    /// The lineage every fence write of the submission acts in: its bound actor's lineage of the submitted name.
    /// A request supplies only the name; without a bound actor there is no lineage.
    pub fn fence_namespace(&self) -> Option<FenceNamespace> {
        let adapter = self.adapter.as_ref()?;
        adapter.submit.fence_namespace(adapter.fence_actor?)
    }

    pub fn fence_premises(&self) -> Option<&FencePremises> {
        self.adapter.as_ref().map(|adapter| &adapter.fences)
    }

    /// The principal and submission of an adapter transaction.
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &rtdb_typed::submit::Submit)> {
        self.adapter.as_ref().map(|submission| (&submission.principal, &submission.submit))
    }

    /// Whether deciding this request can record an erasure: an erase in either branch, or a typed submission that erases
    /// units. Such a request is decided only at a keeper-witnessed grant, where its time is stamped at the witness
    /// ceiling ([`crate::time_window::erase_stamp`]).
    pub fn may_erase(&self) -> bool {
        self.then.erases() || self.otherwise.erases() || self.adapter_submit().is_some_and(|(_, submit)| submit.erases())
    }

    /// Carries the trusted adapter's authorization to request a SPAN turn.
    pub fn with_span(mut self, span: bool) -> Self {
        if let Some(submission) = &mut self.adapter {
            submission.span = span.then_some(Span::Requested);
        }
        self
    }

    pub fn settle_publication(mut self, edit: rtdb_fold_persisted::history::StagingRootEdit) -> Result<Self> {
        let submission = self.adapter.as_mut().filter(|submission| submission.publication_manifest.is_some())
            .ok_or_else(invalid_record)?;
        if edit.next.charged_bytes() >= edit.predecessor.charged_bytes() { return Err(invalid_record()); }
        submission.publication_settlement = Some(edit);
        Ok(self)
    }

    pub fn with_publication_lease(mut self, live_until: Option<Timestamp>) -> Result<Self> {
        let submission = self.adapter.as_mut().filter(|submission| submission.publication_manifest.is_some())
            .ok_or_else(invalid_record)?;
        submission.publication_live_until = live_until;
        Ok(self)
    }

    pub fn publication_live_until(&self) -> Option<Timestamp> {
        self.adapter.as_ref()?.publication_live_until
    }

    pub fn with_binding_retirement(mut self, retirement: Option<BindingRetirement>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.binding_retirement = retirement;
        }
        self
    }

    pub fn binding_adoption(&self) -> Option<&rtdb_typed::erase::binding::AdoptionEvidence> {
        self.adapter.as_ref()?.binding_adoption.as_deref()
    }

    pub fn with_binding_adoption(mut self, evidence: rtdb_typed::erase::binding::AdoptionEvidence) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.binding_adoption = Some(Arc::new(evidence));
        }
        self
    }

    /// Admit erasure by a fork after the writer observes the end or disposal of every ancestor.
    pub fn with_closed_ancestors(mut self) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.closed_ancestors = true;
        }
        self
    }

    pub fn with_hold_family(mut self, versions: Vec<rtdb_typed::submit::FamilyHoldVersion>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.hold_family = Some(versions.into());
        }
        self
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

    pub fn with_submit_work(mut self, work: Option<rtdb_typed::submit::SubmitWork>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.work = work;
        }
        self
    }

    /// The reader scope the request's decision reads under, `None` for a request with no adapter submission.
    pub fn read_scope(&self) -> Option<&rtdb_value::labels::ReaderScope> {
        self.adapter.as_ref().map(|adapter| adapter.visibility.read_scope())
    }

    /// The authenticated answer for this exact seal and recipe, if it opened.
    pub fn opened_answer(&self, sealed: &[u8], recipe: &[u8]) -> Option<&rtdb_typed::recorded_answer::RecordedAnswer> {
        let key = (sealed.to_vec(), rtdb_typed::recorded_answer::recipe_digest(recipe));
        self.adapter.as_ref()?.answers.get(&key)?.as_ref().ok()
    }

    /// Records the caller's reservation turn (SHARD-v2 R40): its attempt and standing.
    pub fn with_turn(mut self, turn: rtdb_typed::reservation::Turn) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.turn = turn;
        }
        self
    }

    /// The reservation turn the decision is ordered by, `None` for a request without a typed submission.
    pub fn turn(&self) -> Option<&rtdb_typed::reservation::Turn> {
        self.adapter.as_ref().map(|adapter| &adapter.turn)
    }

    /// The ticket held by this submission, when it has a dedicated attempt.
    pub fn ticket(&self) -> Option<&rtdb_typed::reservation::Ticket> {
        self.turn()?.attempt.as_ref()
    }

    fn written_by_every_branch(&self) -> BTreeSet<TableRef> {
        fn rows(ops: &[rtdb_typed::submit::Mutation]) -> BTreeSet<TableRef> {
            use rtdb_typed::submit::Mutation;
            ops.iter().filter_map(|op| match op {
                Mutation::InstantSeries(edit) => Some(edit.table.table_ref()),
                Mutation::Put { table, .. } | Mutation::PutBound { table, .. }
                | Mutation::Delete { table, .. } | Mutation::Retract { table, .. } => Some(table.table_ref()),
                _ => None,
            }).collect()
        }
        let mut tables: BTreeSet<TableRef> = self.then.tables().cloned().collect();
        if !self.otherwise.is_empty() {
            let otherwise: BTreeSet<TableRef> = self.otherwise.tables().cloned().collect();
            tables.retain(|table| otherwise.contains(table));
        }
        if let Some((_, submit)) = self.adapter_submit() {
            let mut typed = rows(&submit.ops);
            if let Some(alternative) = &submit.alternative {
                let other = rows(&alternative.on_false);
                typed.retain(|table| other.contains(table));
            }
            tables.extend(typed);
        }
        tables
    }

    fn puts_qualifying(&self, table: &TableRef, rule: &GroupedCount) -> bool {
        fn binary(row: &Row, column: &str) -> Option<Vec<u8>> {
            match row.cells.get(column) {
                Some(Cell::Value(Value::Binary(bytes) | Value::FixedSizeBinary(bytes))) => Some(bytes.clone()),
                _ => None,
            }
        }
        let qualifies = |effects: &Effects| effects.rows.iter().any(|effect| matches!(effect,
            RowEffect::Put { table: put, rows, .. } if put == table
                && rows.iter().any(|row| rule.equals.iter().all(|(column, expected)| binary(row, column).as_deref() == Some(expected.as_slice())))));
        qualifies(&self.then) && (self.otherwise.is_empty() || qualifies(&self.otherwise))
    }

    /// Refuses [`CONSTRAINT_ABOVE_WRITER`](crate::errors::CONSTRAINT_ABOVE_WRITER) where `visibility` does not clear
    /// a constraint domain the request's keys determine, read off the definitions `meta` holds (SHARD-v2 R45).
    pub fn require_constraint_domains(&self, meta: &DbHead, visibility: Option<&DecisionVisibility>) -> Result<()> {
        let visibility = visibility.or_else(|| self.adapter.as_ref().map(|adapter| &adapter.visibility));
        let Some(visibility) = visibility.filter(|visibility| !visibility.is_unrestricted()) else { return Ok(()) };
        let above = || Anomaly::from_code(crate::errors::CONSTRAINT_ABOVE_WRITER, "The constraint is above the writer");
        for table in self.written_by_every_branch() {
            let Some(definition) = meta.table(&table).filter(|definition| !definition.dropped) else { continue };
            let label = meta.visibility(&table);
            let governed = label.is_some();
            if !definition.constraints.is_empty() && visibility.require(governed, None).is_err() {
                return Err(above());
            }
            for rule in definition.grouped_constraints.values() {
                if !rule.equals.is_empty() && !self.puts_qualifying(&table, rule) {
                    continue;
                }
                let fixed = label.and_then(|label| rule.equals.get(&label.column)).map(Vec::as_slice);
                if visibility.require(governed, fixed).is_err() {
                    return Err(above());
                }
            }
        }
        Ok(())
    }

    /// Records every owner's exact unique-key claims at the decision's predecessor (SHARD-v2 R45).
    pub fn with_unique_claims(mut self, claims: UniqueClaims) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.unique_claims = Some(claims);
        }
        self
    }

    /// The owners' unique-key claims at the decision's predecessor, `None` where none were assembled (N = 1).
    pub fn unique_claims(&self) -> Option<&UniqueClaims> { self.adapter.as_ref().and_then(|adapter| adapter.unique_claims.as_ref()) }

    /// Records every owner's kept-count partials at the decision's predecessor, which an answer guard's exact re-evaluation sums.
    pub fn with_owner_kept(mut self, kept: OwnerKeptPartials) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.owner_kept = Some(kept);
        }
        self
    }

    /// Records the owners' judgment of the witnessed guard `sealed`, which the decision takes as the guard's answer.
    pub fn with_owner_judgment(mut self, sealed: Vec<u8>, judgment: OwnerJudgment) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.owner_judgments.insert(sealed, judgment);
        }
        self
    }

    /// Whether authority must accompany this request to a decision that evaluates user-supplied conditions.
    pub fn owner_counter_settlement(&self) -> Option<&rtdb_typed::owner_counter::Settlement> {
        self.adapter_submit()?.1.owner_counter_settlement()
    }

    pub fn reads_for_decision(&self) -> bool {
        !self.guards.is_empty() || !self.requires.is_empty()
            || self.adapter.as_ref().is_some_and(|adapter| !adapter.submit.unique_conditions().is_empty()
                || adapter.submit.fit_condition().is_some() || adapter.submit.scoped_unique().is_some()
                || adapter.submit.all_ops().any(|op| matches!(op, rtdb_typed::submit::Mutation::RequireUnique(_))))
            || [&self.then, &self.otherwise].into_iter().flat_map(|branch| &branch.rows)
                .any(|effect| matches!(effect, RowEffect::Put { if_absent: true, .. }))
    }

    /// Whether the request only validates: no adapter submission and no effects in either branch.
    /// It answers at the acquired basis and publishes no record.
    pub fn validates_only(&self) -> bool {
        self.adapter.is_none() && self.otherwise.is_empty() && self.then.is_empty()
    }

    /// An ordinary write, including a session write carrying its pre-resolution intent fingerprint.
    pub fn is_row_or_catalog_write(&self) -> bool {
        self.adapter.is_none()
            && !self.validates_only()
            && [&self.then, &self.otherwise].into_iter().flat_map(|branch| &branch.rows)
                .all(|effect| matches!(effect, RowEffect::Put { .. } | RowEffect::Delete { .. }))
    }

    pub fn client_admission_digest(&self) -> Option<[u8; 32]> {
        self.client_admission_tag.as_ref().map(ClientAdmission::digest)
    }

    pub(crate) fn client_admission_payload_bytes(&self) -> usize {
        match &self.client_admission_tag {
            Some(ClientAdmission::Payload(tag)) => tag.payload().len(),
            _ => 0,
        }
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

    pub fn uses_erasure(&self) -> bool {
        self.then.erases() || self.otherwise.erases()
            || self.adapter_submit().is_some_and(|(_, submit)| submit.erases())
    }

    pub fn receipt_namespace(&self, scope: Option<[u8; 32]>) -> Option<[u8; 32]> {
        scope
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
        match self {
            Self::Value(value) => value.clone(),
            Self::TxTime => Value::Timestamp {
                value: cut.system_time.0, unit: TimeUnit::Microsecond, timezone: Some("UTC".into()),
            },
            Self::TxBasis => Value::Binary(cut.basis.to_bytes().to_vec()),
        }
    }
}

#[derive(Clone, Debug)]
pub struct Row {
    pub id: EntityId,
    pub valid: Option<ValidTime>,
    /// Its canonical bytes carry these in name order.
    pub cells: StructFields<Cell>,
}

/// A typed row effect of a guarded write, keyed by `(table, _id)` (Pass E §2, §3.6).
#[derive(Clone, Debug)]
pub enum RowEffect {
    Put { table: TableRef, rows: Vec<Row>, if_absent: bool },
    Delete { table: TableRef, ids: Vec<EntityId>, valid: Option<ValidTime> },
    DeletePlaced { table: TableRef, rows: Vec<PlacedEntity>, valid: Option<ValidTime> },
    /// `permit_digest` is the adapter erase's permit, kept in the erase record for audit and never judged.
    Erase { table: TableRef, ids: Vec<EntityId>, permit_digest: Option<[u8; 32]> },
    ErasePlaced { table: TableRef, rows: Vec<PlacedEntity>, permit_digest: Option<[u8; 32]> },
}

/// A typed catalog effect of a guarded write (Pass E §2, §3.6).
#[derive(Clone, Debug)]
pub enum CatalogEffect {
    Declare { table: TableRef, change: Declaration },
}

impl RowEffect {
    /// The table whose rows the effect writes.
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Put { table, .. } | Self::Delete { table, .. } | Self::DeletePlaced { table, .. }
            | Self::Erase { table, .. } | Self::ErasePlaced { table, .. } => table,
        }
    }

    pub fn is_erase(&self) -> bool { matches!(self, Self::Erase { .. } | Self::ErasePlaced { .. }) }
}

impl CatalogEffect {
    /// The table the effect declares.
    pub fn table(&self) -> &TableRef {
        match self {
            Self::Declare { table, .. } => table,
        }
    }
}

/// The effects one branch of a guarded write applies: its catalog effects, then its row effects (Pass E §2, §3.2).
#[derive(Clone, Debug, Default)]
pub struct Effects {
    pub catalog: Vec<CatalogEffect>,
    pub rows: Vec<RowEffect>,
}

impl Effects {
    /// A branch of row effects alone.
    pub fn rows(rows: Vec<RowEffect>) -> Self { Self { catalog: Vec::new(), rows } }

    /// A branch of catalog effects alone.
    pub fn catalog(catalog: Vec<CatalogEffect>) -> Self { Self { catalog, rows: Vec::new() } }

    pub fn is_empty(&self) -> bool { self.catalog.is_empty() && self.rows.is_empty() }

    /// The tables the branch declares or writes rows into, catalog effects' first.
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> {
        self.catalog.iter().map(CatalogEffect::table).chain(self.rows.iter().map(RowEffect::table))
    }

    pub fn erases(&self) -> bool { self.rows.iter().any(RowEffect::is_erase) }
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
    Visibility(Visibility),
    SingleLabelPerTx,
    /// Lets the adapter's erase action name the table.
    Erasable,
    /// Declares whether the table admits archive history reads (`Archive`) or only current reads (`Current`).
    History(rtdb_fold_persisted::meta::HistoryAccess),
    /// Removes the table's ordered or side index of that name.
    DropIndex(String),
    /// Fixes the table's placement class (SHARD-v1 §7).
    Place(rtdb_value::id::PlacementClass),
}
