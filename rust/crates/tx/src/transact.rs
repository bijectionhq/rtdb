use rtdb_value::admission::ClientAdmissionTag;
use rtdb_value::coord::HOME_OWNER;
use rtdb_typed::summary_witness::SummaryWitness;
use rtdb_typed::filter::WitnessSelection;
use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use bytes::Bytes;
pub(crate) use {
    rtdb_fold_persisted::meta::{BranchTable, CountRange, GroupedCount, IndexDefinition},
    rtdb_value::labels::Visibility,
};
use crate::transaction_api::settlement::Outcome;
use rtdb_value::labels::DecisionVisibility;
use {
    rtdb_value::{labels::LabelScope, error::{Anomaly, Result}, id::{EntityId, Place, TableRef}, time::Interval, logical::{LogicalType, TimeUnit}, ordered::StructFields, timestamp::Timestamp, value::Value, coord::Cut as Basis},
    rtdb_keys::claims::{Claim, ClaimEvidence, ClaimVerifier},
    rtdb_value::claim::ClaimRegion,
    rtdb_format::SystemColumn,
};
mod reaction_layout;
pub use reaction_layout::{LayoutRead, seal_layout_read};

use crate::{errors::invalid_record, ledger::TxKey, record_effect::Effect, valid_time::ValidTime};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod adapter_resolve;
pub use adapter_resolve::erasure::retained_hold_versions;
pub use adapter_resolve::retired_sources_evidence;
pub mod answer_replay;
pub use adapter_resolve::{
    ADAPTER_RECEIPT_RETENTION, OwnsTablePlace, WitnessPart, adapter_receipt_retention, indexed_guard_part, judge_unchanged_witness_parts,
    judge_witness_parts, live_witness, witness_part, witness_part_for_tables,
};
pub use rtdb_index_witness::footprint::Use;
mod candidate;
mod fences;
pub use fences::{FenceAdmission, FenceEnrollment, FenceGate, FencePremises};
mod outcome;
pub(crate) use outcome::{adapter_refusal, adapter_refusal_of};
mod unique_claims;
pub use unique_claims::{UniqueClaim, UniqueClaims};
pub(crate) mod decide;
mod entry;
mod dated_work;
use rtdb_typed::erase::dated_work::DatedUnitAdmission;
pub(crate) use entry::has_trust_batch;
pub use entry::{EntryBatch, Metadata, MetadataSections, is_trust_only_entry, trust_only_entry};
pub mod db_writer;
pub use db_writer::HeadState;

/// Whether `receipt` is a recorded refusal of a total bound (SHARD-v2 R65): terminal and typed, it has a receipt share and no effects.
pub fn recorded_total_bound_refusal(receipt: &Receipt) -> bool {
    matches!(&receipt.adapter, Some(rtdb_typed::submit::Evidence::Refused(cause)) if cause.bound_denial().is_some())
}
use rtdb_fold_core::temporal::time_map::receipts_table;
use rtdb_value::coord::TimedCut as Cut;
/// The ownership key of a row (SHARD-v2 R57), under a name that leaves this module's `Cell` the value of a column.
pub use rtdb_value::cell::Cell as RowCell;
pub(crate) use rtdb_fold_persisted::history::DbHead;
use rtdb_fold_persisted::persisted::{ReadKey, ReadSet};
pub mod peer;
pub(crate) mod frame;
mod publication;
pub(crate) mod receipts;
use receipts::{StoredReceipt, replay, unknown_receipt, validate_key};
pub use receipts::{Lookup, ReceiptMatch, RetryVerdict, read_until, require_retained_staging_release};
pub use adapter_resolve::probe_single_log_descendant_bindings;
pub(crate) mod state;
pub use state::{
    AlignedReceiptReplay, Applied, PreparedAppend, RebindableAppend, ReceiptReplay, ReceiptRoute, Resolved, TransactState, read_keys_for_write,
};
pub mod system_tables;

pub use frame::{Decision, Frame, GrantedTime};

pub enum LiveWitness {
    Stable { expiry: Option<Timestamp> },
    /// `at` is the commit that invalidated the witness, or the judged cut where only the clock did.
    Invalidated { at: rtdb_value::coord::Version },
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Window {
    pub not_before: Option<Timestamp>,
    pub before: Option<Timestamp>,
    pub not_after: Option<Timestamp>,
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
    ReactionLayout(reaction_layout::LayoutWitness),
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
    /// The settlement of each owner of a database of shards that holds parts of the publication (SHARD-v2 R37, R57 §7): its
    /// staging-root edit, prepared at the root it held, and the units of the parts it releases. The shard runtime judges each
    /// at its owner's state at the granted predecessor and installs each in that owner's share of the one `Xact`. Request-local,
    /// excluded from canonical bytes; `None` at N = 1 and on a single owner's publication, which settles by
    /// [`Self::publication_settlement`].
    /// Request-local authority, excluded from its canonical bytes.
    pub(crate) visibility: rtdb_value::labels::DecisionVisibility,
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
        (rtdb_typed::filter::Predicate, Option<rtdb_value::coord::Version>),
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
    /// Request-local memo of the submit/publication/fence/custody fingerprint before client-admission binding.
    pub(crate) cached_base_fingerprint: std::sync::OnceLock<[u8; 32]>,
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
    Checked { first: Option<rtdb_value::coord::Version>, expiry: Option<Timestamp> },
}

/// Every owner's signed kept-count partials at one pinned predecessor (SHARD-v2 R57 §3.1, R38, R45): the residue of an erased,
/// expired place is the sum of the partials of every owner it had at the cut, never the deciding head's alone. The shard writer
/// that collected the owners' heads at the decision's predecessor supplies it with an answer guard's judgment.
pub trait OwnerKept: Send + Sync {
    /// The places of `section` some owner holds a kept count of at or before `through`, each listed once.
    fn places(&self, section: &rtdb_index::section::SectionKey, through: (Timestamp, u64)) -> Vec<Vec<u8>>;
    /// The kept counts of `place` at or before `through`, by admission time, summed over the owners of the place.
    /// Refused where the owners of the place at the pinned predecessor cannot be named: a partial is never left out.
    fn timeline(&self, section: &rtdb_index::section::SectionKey, place: &[u8], through: (Timestamp, u64)) -> rtdb_value::error::Result<Vec<(Timestamp, u64)>>;
    /// The grouped residue under the ordered `prefix` of `place` (its place and group fields) of `section` at `cut`, admitted
    /// before `valid_until`, summed over the owners of the place at the pinned predecessor before any overflow applies
    /// (SHARD-v2 R44, R57 §3.1). Refused where the owners of the place cannot be named: a partial is never left out.
    fn grouped(
        &self, section: &rtdb_index::section::SectionKey, place: &[u8], prefix: &[u8], cut: rtdb_value::coord::TimedCut,
        valid_until: Timestamp, width: usize,
    ) -> rtdb_value::error::Result<rtdb_index::section::WideSummary>;
    /// Every owner, at the pinned predecessor, of any one of `places` of `table` (SHARD-v2 R38): the owner evidence a signed
    /// section or ranked answer is replayed on, merged across the owners as a read across them merges (each owner's signed
    /// entries kept to the places it owned at the pin, then one union), so a replay across owners answers as at N = 1. `None`
    /// where an owner of a place has no head collected at the pin: the evidence is missing, which judges the answer an invalid
    /// witness, never unchanged. No places at all is the deciding owner's own.
    fn answer_owners(&self, table: &TableRef, places: &BTreeSet<Vec<u8>>) -> rtdb_value::error::Result<Option<Vec<AnswerOwner>>>;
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
/// marker is `marker`, at the cut `cap` (time `cap_time`), ended (SHARD-v2 R60 §3): [`crate::errors::RESERVATION_RESTORED`],
/// naming the marker and the cut as an undone position's refusal does.
pub fn reservation_restored(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Anomaly {
    Anomaly::undone_by(
        crate::errors::RESERVATION_RESTORED, "The reservation belongs to an incarnation an in-place restore ended",
        database, marker, cap, cap_time,
    )
}

/// The answer for a retry key of `database` whose receipt the in-place restore `mark` undid: [`crate::errors::RECEIPT_RESTORED`],
/// naming the marker and the cut as [`reservation_restored`] does, with the prior use unknown. It is evidence that the key was
/// used, not that its effect survives, and grants no fresh decision under the key.
pub fn receipt_restored(database: [u8; 16], mark: rtdb_history::lineage::RestoreMark) -> Anomaly {
    let cap_time = (mark.cap != rtdb_value::timestamp::Timestamp::MIN).then_some(mark.cap.0);
    Anomaly::undone_by(
        crate::errors::RECEIPT_RESTORED, "The key was used in history an in-place restore undid",
        database, mark.at, mark.position, cap_time,
    ).with_prior_use_unknown()
}

/// The refusal at the successor of a reservation ticket or deciding conflict of the database it succeeded (SHARD-v2 R60 §3):
/// [`crate::errors::RESERVATION_SUCCEEDED`], naming the successor and the cut it was born at (as the marker and the cap of the
/// successor's line) and the predecessor.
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

/// What a signed answer's replay reads of one owner of a placed database at the pinned predecessor (SHARD-v2 R38): the owner's
/// head as the pin collected it, and which places it answers for there.
#[derive(Clone)]
pub struct AnswerOwner {
    pub shard: u32,
    pub head: rtdb_fold_persisted::head::HeadState,
    /// Whether the owner holds cells of the place at the pin: its signed entries and rows of any other place are kept out of the
    /// merge (R30, filtered before any union).
    pub owns: std::sync::Arc<dyn Fn(&[u8]) -> rtdb_value::error::Result<bool> + Send + Sync>,
    /// Whether the owner holds the place's anchor cell at the pin: the one owner whose head holds the place's published text
    /// statistics (R57 §3.1), never summed across owners.
    pub anchors: std::sync::Arc<dyn Fn(&[u8]) -> rtdb_value::error::Result<bool> + Send + Sync>,
}

impl std::fmt::Debug for AnswerOwner {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { write!(formatter, "AnswerOwner({:?})", self.shard) }
}

/// A shared [`OwnerKept`].
#[derive(Clone)]
pub struct OwnerKeptPartials(pub std::sync::Arc<dyn OwnerKept>);

impl std::fmt::Debug for OwnerKeptPartials {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { formatter.write_str("OwnerKeptPartials(..)") }
}

/// The kernel's guarded write (pass E): guards judged at the order point, then the `then` [`Effects`] when they hold
/// and the `otherwise` [`Effects`] when they do not, under the request's key, window and requirements.
/// Its canonical bytes are the tx outcome family's `rtdb.tx.GuardedWrite` message, key first.
#[derive(Clone, Debug)]
pub struct GuardedWrite {
    pub key: Vec<u8>,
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
    /// The fingerprint a session write is decided under, which its canonical bytes leave out ([`peer`] forwards it).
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
    fn digest(&self) -> [u8; 32] {
        match self {
            Self::Payload(tag) => tag.commitment(),
            Self::Commitment(digest) => *digest,
        }
    }
}

/// Precedes an anchored request's canonical encoding, followed by its anchor place's 4 bytes. Its first byte, `0xff`,
/// names wire type 7, which no protobuf key takes, so no `rtdb.tx.GuardedWrite` encoding begins with it.
const ANCHOR_CANONICAL: &[u8] = b"\xffrtdb.place.anchor.v1\0";

/// Custody of the authenticated address presented by an answer guard.
#[async_trait::async_trait]
pub trait AnswerHolds: Send + Sync {
    async fn redeem(&self, handle: rtdb_index::read_token::AnswerHandle) -> Result<bytes::Bytes>;
}

#[async_trait::async_trait]
impl AnswerHolds for rtdb_reclaim_ledger::held_answers::HeldAnswers {
    async fn redeem(&self, handle: rtdb_index::read_token::AnswerHandle) -> Result<bytes::Bytes> {
        self.get(handle).await
    }
}

/// Authenticate the fixed-width handle before reading its named ranges.
pub async fn open_adapter_answer(
    database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, sealed: &[u8], recipe: &[u8],
) -> Result<rtdb_typed::recorded_answer::RecordedAnswer> {
    use rtdb_index::read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken};
    let address = rtdb_unit_store::crypt::tokens::open_read_token::<AnswerReadToken>(database, keys, sealed).await?;
    let handle = AnswerHandle::from_bytes(&address)?;
    let recipe = rtdb_unit_store::crypt::tokens::open_read_token::<AnswerRecipeToken>(database, keys, recipe).await?;
    let held = answers.redeem(handle).await?;
    rtdb_typed::recorded_answer::RecordedAnswer::open_recorded(handle, &held, &recipe)
}

/// Open only the guards needed by the ordered round, or every submitted guard for eager admission.
async fn open_adapter_guards(
    adapter: &mut AdapterSubmission, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
    answers: &dyn AnswerHolds, round: Option<GuardRound>,
) {
    use rtdb_typed::submit::{Branch, Guard};
    use rtdb_unit_store::crypt::tokens;

    let submit = &adapter.submit;
    let guards = submit.selection_guards().filter(|_| round.is_none_or(|round| round == GuardRound::Selection))
        .chain([Branch::Primary, Branch::Alternative].into_iter()
            .filter(|branch| round.is_none_or(|round| round == GuardRound::Arm(*branch)))
            .flat_map(move |branch| submit.arm_observations(branch)));
    for guard in guards {
        match guard {
            Guard::Witnessed { sealed } if !adapter.witnesses.contains_key(sealed) => {
                let opened = match tokens::open_derived_witness(database, keys, sealed).await {
                    Ok(witness) => Ok(OpenedWitness::Derived(witness)),
                    Err(error) if error.is(&rtdb_value::error::Kind::Incorrect(rtdb_value::error::IncorrectKind::InvalidReadWitness)) =>
                        reaction_layout::open_layout_witness(database, keys, sealed).await.map(OpenedWitness::ReactionLayout),
                    Err(error) => Err(error),
                };
                if let Some(work) = &adapter.work { work.witness_checked(); }
                adapter.witnesses.insert(sealed.clone(), opened);
            }
            Guard::Answer { sealed, recipe } => {
                let key = (sealed.clone(), rtdb_typed::recorded_answer::recipe_digest(recipe));
                if !adapter.answers.contains_key(&key) {
                    let opened = open_adapter_answer(database, keys, answers, sealed, recipe).await;
                    if let Some(work) = &adapter.work { work.witness_checked(); }
                    adapter.answers.insert(key, opened);
                }
            }
            _ => {}
        }
    }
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

    fn require_reaction_admission(&self) -> Result<()> {
        if let Some(adapter) = &self.adapter {
            adapter.submit.require_reaction_admission(adapter.publication_manifest.is_some())?;
        }
        Ok(())
    }

    /// Bind an admitted structured stamp to a typed decision and its canonical retries.
    pub fn with_custody_edep(mut self, cover: Option<u64>) -> Result<Self> {
        let adapter = self.adapter.as_mut().ok_or_else(invalid_record)?;
        adapter.custody_edep = cover;
        adapter.cached_base_fingerprint = std::sync::OnceLock::new();
        Ok(self)
    }

    pub fn with_fence_premises(mut self, fences: FencePremises) -> Result<Self> {
        let adapter = self.adapter.as_mut().ok_or_else(invalid_record)?;
        adapter.fences = fences;
        adapter.cached_base_fingerprint = std::sync::OnceLock::new();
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

    pub fn fence_read_count(&self) -> Option<(rtdb_typed::fence::FenceNamespace, u64)> {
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
    pub fn fence_namespace(&self) -> Option<rtdb_typed::fence::FenceNamespace> {
        let adapter = self.adapter.as_ref()?;
        adapter.submit.fence_namespace(adapter.fence_actor?)
    }

    pub fn fence_premises(&self) -> Option<&FencePremises> {
        self.adapter.as_ref().map(|adapter| &adapter.fences)
    }

    pub fn with_publication_premises<'a>(mut self, parts: impl IntoIterator<Item = &'a crate::publication::Part>) -> Result<Self> {
        let adapter = self.adapter.as_mut().filter(|adapter| adapter.publication_manifest.is_some()).ok_or_else(invalid_record)?;
        for part in parts {
            if let Some(expected) = part.expected_incarnation() {
                if adapter.fences.expected_incarnation.is_some_and(|existing| existing != expected) {
                    return Err(rtdb_value::error::Anomaly::from_code(
                        rtdb_typed::errors::INCARNATION_CHANGED, "Publication parts name different database incarnations",
                    ));
                }
                adapter.fences.expected_incarnation = Some(expected);
            }
            adapter.fences.claims.extend_from_slice(part.fence_claims());
        }
        Ok(self)
    }

    /// The publication intent a typed Publish's receipt row retains: its intent bound to its custody dependency and client admission
    /// tag. `None` for a request that publishes nothing.
    pub(crate) fn retained_publication_intent(&self) -> Option<[u8; 32]> {
        let adapter = self.adapter.as_ref()?;
        Some(crate::publication::retained_intent(adapter.publication_intent?, adapter.custody_edep, self.client_admission_digest()))
    }

    /// The principal and submission of an adapter transaction.
    pub fn adapter_submit(&self) -> Option<(&[u8; 32], &rtdb_typed::submit::Submit)> {
        self.adapter.as_ref().map(|submission| (&submission.principal, &submission.submit))
    }

    /// Carries the trusted adapter's authorization to request a SPAN turn.
    pub fn with_span(mut self, span: bool) -> Self {
        if let Some(submission) = &mut self.adapter {
            submission.span = span.then_some(Span::Requested);
        }
        self
    }

    /// The transaction an adapter submission by `principal` resolves as, under its principal-scoped receipt key.
    pub fn adapter(principal: [u8; 32], submit: rtdb_typed::submit::Submit) -> Self {
        Self::adapter_admitted(principal, submit, rtdb_value::labels::DecisionVisibility::unrestricted())
    }

    pub fn adapter_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, visibility: rtdb_value::labels::DecisionVisibility,
    ) -> Self {
        Self::typed_request(principal, submit, None, visibility)
    }

    pub fn publication_admitted(
        principal: [u8; 32], submit: rtdb_typed::submit::Submit, manifest: [u8; 32],
        tail: Option<&crate::publication::Part>, visibility: DecisionVisibility,
    ) -> Self {
        let intent = crate::publication::publish_intent(manifest, tail, submit.within);
        Self::typed_request(principal, submit, Some((manifest, intent)), visibility)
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

    pub fn reuse_staged_guards<'a>(
        mut self, entries: impl IntoIterator<Item = (&'a crate::publication::Part, &'a rtdb_fold_persisted::history::StagedUnchangedPrefix)>,
    ) -> Result<Self> {
        let submission = self.adapter.as_mut().filter(|submission| submission.publication_manifest.is_some())
            .ok_or_else(invalid_record)?;
        for (part, prefix) in entries {
            let guards: Vec<_> = part.guards().collect();
            for &index in &prefix.guards {
                let Some(rtdb_typed::submit::Guard::Unchanged { predicate, since }) = guards.get(index as usize).copied()
                    else { return Err(invalid_record()); };
                if *since > prefix.through { return Err(invalid_record()); }
                let cached = submission.staged_unchanged.entry((predicate.clone(), *since)).or_insert((prefix.through, prefix.mask));
                if prefix.through > cached.0 { *cached = (prefix.through, prefix.mask); }
            }
            for &index in &prefix.absent_guards {
                let Some(rtdb_typed::submit::Guard::Absent { predicate }) = guards.get(index as usize).copied()
                    else { return Err(invalid_record()); };
                if predicate.pinned_keys().is_some() { return Err(invalid_record()); }
                let cached = submission.staged_absent.entry(predicate.clone()).or_insert((prefix.through, prefix.mask));
                if prefix.through > cached.0 { *cached = (prefix.through, prefix.mask); }
            }
        }
        Ok(self)
    }




    fn typed_request(
        principal: [u8; 32], mut submit: rtdb_typed::submit::Submit,
        publication: Option<([u8; 32], [u8; 32])>, visibility: DecisionVisibility,
    ) -> Self {
        submit.resolve_literal_unions();
        let (publication_manifest, publication_intent) = publication.unzip();
        Self {
            key: crate::adapter::submission_key(&principal, &submit.retry_key, publication_manifest),
            require: Vec::new(),
            window: Window::default(),
            guards: Vec::new(),
            then: Effects::default(),
            otherwise: Effects::default(),
            requires: Vec::new(),
            adapter: Some(AdapterSubmission {
                principal, span: None, submit, custody_edep: None, generation_lease: None, work: None, publication_manifest, publication_intent, publication_settlement: None,
                fences: FencePremises::default(), fence_gate: None, fence_admission: None, fence_read_count: None, fence_actor: None,
                publication_live_until: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                witnesses: Default::default(), answers: Default::default(), owner_judgments: Default::default(), owner_indexed_guards: Default::default(), owner_kept: None,
                turn: Default::default(), unique_claims: None, closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None,
                cached_base_fingerprint: std::sync::OnceLock::new(),
            }),
            request_digest: None,
            request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        }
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

    pub async fn open_adapter_witnesses(
        mut self, database: uuid::Uuid, keys: &dyn rtdb_keys::tokens::TokenKeyRing,
        answers: &dyn AnswerHolds,
    ) -> Self {
        if let Some(adapter) = &mut self.adapter {
            open_adapter_guards(adapter, database, keys, answers, None).await;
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

    /// The tables every branch the request may take writes or declares (SHARD-v2 R45): the constraint domains its decision is
    /// judged over whichever branch it takes.
    fn written_by_every_branch(&self) -> BTreeSet<TableRef> {
        fn rows(ops: &[rtdb_typed::submit::Mutation]) -> BTreeSet<TableRef> {
            use rtdb_typed::submit::Mutation;
            ops.iter().filter_map(|op| match op {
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

    /// Whether every branch of the request puts, into `table`, a row that qualifies for the grouped constraint `rule` by its own
    /// cells (the rule's `equals` all hold of the row's literal cells): the rule's group is moved whichever branch is taken,
    /// which the request's keys alone prove.
    fn puts_qualifying(&self, table: &TableRef, rule: &rtdb_fold_persisted::meta::GroupedCount) -> bool {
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

    /// Refuses [`CONSTRAINT_ABOVE_WRITER`](crate::errors::CONSTRAINT_ABOVE_WRITER) where `visibility` (the admitted caller's, else
    /// the adapter submission's) does not clear a constraint domain the request's keys determine, read off the definitions `meta`
    /// holds (SHARD-v2 R45), before any hold is taken or any partial read. Every domain the plan fixes is judged here:
    ///
    /// - a table every branch writes with an ordered range constraint: the whole table;
    /// - a grouped constraint with no `equals`, which every row of such a table counts towards: the whole table;
    /// - a grouped constraint with `equals`, where every branch puts a row whose own cells satisfy them: the label `equals` fixes on
    ///   the table's label column, else the whole table (the same domain the decision's clearance takes).
    ///
    /// What depends on stored data stays with the decision: a delete or an erase names a row whose cells only the store holds, so
    /// whether it moves a constrained group is the decision's to prove. An unrestricted caller clears everything.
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

    pub fn claims(&self) -> impl Iterator<Item = &Claim> {
        self.requires.iter().chain(&self.guards).filter_map(|guard| match guard {
            Guard::Unchanged(claim) => Some(claim),
            _ => None,
        })
    }

    pub fn logical_sha256(&self) -> Result<[u8; 32]> {
        Ok(Sha256::digest(self.canonical_request()?.as_bytes()).into())
    }

    fn retry_fingerprint(&self, canonical: &CanonicalRequest) -> [u8; 32] {
        self.request_digest.unwrap_or_else(|| Sha256::digest(canonical.as_bytes()).into())
    }

    fn retained_retry_fingerprint(&self, not_after: Option<Timestamp>) -> Result<[u8; 32]> {
        let timing = if self.adapter.is_none() { Window { not_after, ..self.window } } else { self.window };
        Ok(self.retry_fingerprint(&self.canonical_request_with_window(timing)?))
    }

    pub fn canonical_request(&self) -> Result<CanonicalRequest> {
        self.canonical_request_with_window(self.window)
    }

    fn canonical_request_with_window(&self, timing: Window) -> Result<CanonicalRequest> {
        let payload = crate::family::request::guarded_write(self, timing).encode_to_vec();
        let payload = match self.adapter.as_ref().and_then(|submission| submission.submit.fence_lineage.as_ref().map(|name| (submission.fence_actor, name))) {
            Some((Some(actor), name)) => bind_fence_lineage(payload, actor, name),
            Some((None, _)) => return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A fence lineage needs its authenticated actor")),
            None => payload,
        };
        let payload = match self.client_admission_digest() {
            Some(tag) => [CLIENT_ADMISSION_CANONICAL, &tag, &payload].concat(),
            None => payload,
        };
        let payload = bind_custody_edep(payload, self.adapter.as_ref().and_then(|submission| submission.custody_edep));
        Ok(CanonicalRequest(match self.anchor {
            Place::Home => payload,
            Place::At(place) => [ANCHOR_CANONICAL, place.as_slice(), payload.as_slice()].concat(),
        }))
    }

    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let (anchor, payload) = split_anchor(bytes);
        let (cover, payload) = split_custody_edep(payload)?;
        let (tag, payload) = split_client_admission_tag(payload)?;
        let (fence_lineage, payload) = split_fence_lineage(payload)?;
        if matches!(payload.first(), Some(0 | 0xff)) { return Err(invalid_record()); }
        let mut request = crate::family::proto::GuardedWrite::decode(payload)
            .map_err(|error| Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.to_string()))
            .and_then(|message| crate::family::request::guarded_write_of(message).map_err(|error| {
                Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.message.unwrap_or_default())
            }))?;
        request.anchor = anchor;
        if let Some(submission) = &mut request.adapter {
            let (actor, name) = fence_lineage.unzip();
            submission.submit.fence_lineage = name;
            submission.fence_actor = actor;
            if !submission.submit.fence_lineage_matches_writes() {
                return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "A fence write and its lineage name travel together"));
            }
            submission.cached_base_fingerprint = std::sync::OnceLock::new();
        } else if fence_lineage.is_some() {
            return Err(invalid_record());
        }
        request.client_admission_tag = tag.map(|tag| ClientAdmission::Commitment(*tag));
        if cover.is_some() {
            request = request.with_custody_edep(cover)?;
        }
        validate_key(&request.key)?;
        if request.canonical_request()?.as_bytes() != bytes {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "The logged transaction request is not canonical"));
        }
        Ok(request)
    }

    pub(crate) fn client_admission_payload_bytes(&self) -> usize {
        match &self.client_admission_tag {
            Some(ClientAdmission::Payload(tag)) => tag.payload().len(),
            _ => 0,
        }
    }

    /// The bytes the batch is admitted against `U` with: the length of its canonical encoding.
    pub fn admission_bytes(&self) -> Result<u64> {
        if let Some((_, submit)) = self.adapter_submit() {
            submit.validate_unit_ids()?;
        }
        let bytes = self.canonical_request()?.as_bytes().len().saturating_add(self.client_admission_payload_bytes());
        Ok(u64::try_from(bytes).unwrap_or(u64::MAX))
    }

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

/// A canonical request's anchor place and the encoding that follows it: `Home` and the whole encoding unless it
/// begins with [`ANCHOR_CANONICAL`].
fn split_anchor(bytes: &[u8]) -> (Place, &[u8]) {
    match bytes.strip_prefix(ANCHOR_CANONICAL).and_then(|rest| rest.split_first_chunk::<4>()) {
        Some((place, rest)) => (Place::At(*place), rest),
        None => (Place::Home, bytes),
    }
}

const CUSTODY_EDEP_CANONICAL: &[u8] = b"\xffrtdb.custody-edep.v1\0";

fn split_custody_edep(bytes: &[u8]) -> Result<(Option<u64>, &[u8])> {
    let Some(stamped) = bytes.strip_prefix(CUSTODY_EDEP_CANONICAL) else {
        return Ok((None, bytes));
    };
    let (version, payload) = stamped.split_first_chunk().ok_or_else(invalid_record)?;
    Ok((Some(u64::from_be_bytes(*version)), payload))
}

fn bind_custody_edep(payload: Vec<u8>, dependency: Option<u64>) -> Vec<u8> {
    match dependency {
        Some(dependency) => [CUSTODY_EDEP_CANONICAL, &dependency.to_be_bytes(), &payload].concat(),
        None => payload,
    }
}

// The optional v1 prefix precedes the protobuf body and follows any anchor and custody prefixes.
const CLIENT_ADMISSION_CANONICAL: &[u8] = b"\xffrtdb.client-admission.v1\0";

fn split_client_admission_tag(bytes: &[u8]) -> Result<(Option<&[u8; 32]>, &[u8])> {
    let Some(tagged) = bytes.strip_prefix(CLIENT_ADMISSION_CANONICAL) else {
        return Ok((None, bytes));
    };
    let (tag, payload) = tagged.split_first_chunk().ok_or_else(invalid_record)?;
    Ok((Some(tag), payload))
}

// The optional v2 prefix names a fence-writing submit's authenticated stable actor and lineage name. It immediately
// precedes the protobuf body, so a request without a fence write keeps its exact bytes.
const FENCE_LINEAGE_CANONICAL: &[u8] = b"\xffrtdb.fence-lineage.v2\0";

/// The authenticated actor and its lineage name, before the frozen request body.
fn bind_fence_lineage(payload: Vec<u8>, actor: rtdb_typed::fence::FenceActor, lineage: &rtdb_typed::fence::FenceLineageName) -> Vec<u8> {
    let name = lineage.as_str().as_bytes();
    [FENCE_LINEAGE_CANONICAL, &actor.digest(), &[name.len() as u8], name, &payload].concat()
}

type BoundLineage = (rtdb_typed::fence::FenceActor, rtdb_typed::fence::FenceLineageName);

fn split_fence_lineage(bytes: &[u8]) -> Result<(Option<BoundLineage>, &[u8])> {
    let Some(named) = bytes.strip_prefix(FENCE_LINEAGE_CANONICAL) else {
        return Ok((None, bytes));
    };
    let (actor, named) = named.split_first_chunk::<32>().ok_or_else(invalid_record)?;
    let (&len, rest) = named.split_first().ok_or_else(invalid_record)?;
    let (name, payload) = rest.split_at_checked(usize::from(len)).ok_or_else(invalid_record)?;
    let name = std::str::from_utf8(name).ok().and_then(rtdb_typed::fence::FenceLineageName::new).ok_or_else(invalid_record)?;
    Ok((Some((rtdb_typed::fence::FenceActor::new(*actor), name)), payload))
}

/// A [`GuardedWrite`]'s canonical encoding, as its logs record it, digests cover it
/// and peers forward it inside [`peer`]'s encoding. [`GuardedWrite::decode_canonical_request`] decodes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalRequest(Vec<u8>);

impl CanonicalRequest {
    /// The place the request anchored its receipt at.
    pub fn anchor(&self) -> Place { split_anchor(&self.0).0 }

    fn payload(&self) -> Result<&[u8]> {
        let payload = split_custody_edep(split_anchor(&self.0).1)?.1;
        let payload = split_client_admission_tag(payload)?.1;
        let payload = split_fence_lineage(payload)?.1;
        if payload.first() == Some(&0) { return Err(invalid_record()); }
        Ok(payload)
    }
    fn custody_edep(&self) -> Result<Option<u64>> {
        Ok(split_custody_edep(split_anchor(&self.0).1)?.0)
    }

    fn client_admission_digest(&self) -> Result<Option<[u8; 32]>> {
        let (_, payload) = split_anchor(&self.0);
        let (_, payload) = split_custody_edep(payload)?;
        Ok(split_client_admission_tag(payload)?.0.copied())
    }

    pub fn as_bytes(&self) -> &[u8] { &self.0 }

    pub fn decode(&self) -> Result<GuardedWrite> { GuardedWrite::decode_canonical_request(&self.0) }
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
    fn resolve(&self, cut: Cut) -> Value {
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
    /// Deletes rows of a table placed by a column other than `_id` over `valid`, each named by its `_id` and the
    /// locality value that places it (SHARD-v1 §7), as [`RowEffect::Delete`] deletes a home table's rows by `_id`. A
    /// row assigned a new locality value moves: its transaction deletes it here at its old place and puts it at its new
    /// one.
    DeletePlaced { table: TableRef, rows: Vec<PlacedEntity>, valid: Option<ValidTime> },
    /// `permit_digest` is the adapter erase's permit, kept in the erase record for audit and never judged.
    Erase { table: TableRef, ids: Vec<EntityId>, permit_digest: Option<[u8; 32]> },
    /// Erases rows of a table placed by a column other than `_id`, each named by its `_id` and the locality value that
    /// places it (SHARD-v1 §7), as [`RowEffect::Erase`] erases a home table's rows by `_id`. `permit_digest` is as
    /// there.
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
/// A definition takes effect at the transaction's start, so the decision applies every catalog effect before any row
/// effect, each list in order.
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
    /// Fixes the table's placement class (SHARD-v1 §7): only a table that holds no definition and no row yet may be
    /// placed, and a class once held never changes.
    Place(rtdb_value::id::PlacementClass),
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Receipt {
    pub key: Vec<u8>,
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
    /// The retry-ledger retention horizon (`not_after`) under which this receipt is retained.
    pub not_after: Option<Timestamp>,
    /// The admission evidence the writer committed with this decision's application events, released with the receipt
    /// of the write that committed them. Its record carries it in the entry's owner section, not in the receipt row.
    #[serde(skip)]
    pub admission: Option<rtdb_format::event::EventAdmission>,
}

pub const LINEARIZABLE: &str = "linearizable";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
use crate::transaction_api::{TIMED_TRANSACT, TRANSACT_REQUIRES};

#[derive(Clone, Copy)]
pub struct WriteAuthority<'a> {
    pub receipt_namespace: [u8; 32],
    pub labels: Option<&'a LabelScope>,
}

impl WriteAuthority<'_> {
    pub fn all_labels(receipt_namespace: [u8; 32]) -> Self {
        Self { receipt_namespace, labels: None }
    }
}

/// The encoded evidence of one admitted write.
pub fn recorded_admission(admission: rtdb_domain::admission::WriteAdmission) -> Result<rtdb_format::event::EventAdmission> {
    rtdb_format::event::EventAdmission::from_encoded(&rtdb_wire::admission::encode_write_admission(&admission))
}

/// A transaction as its log carries it: its entry's `TxBatch` section embeds it, a cross-shard share carries it whole,
/// both as the tx outcome/retry family's `rtdb.tx.TransactionRecord` message ([`TransactionRecord::encode`]).
#[derive(Debug)]
pub enum TransactionRecord {
    Tx(ResolvedTransact),
}


/// The cell of `id`'s row of `table`, whose placement class is `class` (SHARD-v1 §7, SHARD-v2 R57 §1): `RowCell::Home` for a
/// table not placed, otherwise the first eight bytes of its iid, from its locality value, which `cells` holds for a put.
fn row_cell(
    keys: &rtdb_keys::lineage::LineageKeys, table: &TableRef, class: &rtdb_value::id::PlacementClass, id: &EntityId,
    cells: Option<&StructFields<Value>>,
) -> Result<RowCell> {
    if class.is_home() {
        return Ok(RowCell::Home);
    }
    Ok(RowCell::At(rtdb_fold_persisted::live::row_iid(keys, table, class, id, cells)?.cell()))
}





/// The firing gate's definite verdict on a gated typed Submit: a source the arm consumes is no longer authorized.
/// The Submit's fresh decision is then the frameless recorded `ReactionSourcesRetired` refusal, carrying exactly these
/// keyed retirements (none when every refused source is non-keyed), and no arm is judged.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FiringRefusal {
    pub retirements: Option<rtdb_fold_persisted::history::ReactionRetirements>,
}

#[derive(Clone, Debug)]
pub struct ResolvedTransact {
    fingerprint: [u8; 32],
    /// Its receipt, whose adapter evidence its record does not carry: the submit frame it carries restores it.
    receipt: Receipt,
    /// What it changes beyond its rows, which the head folds ahead of its effects (Pass B §3.4). A record its entry
    /// carries holds none in its batch: the entry carries it as its owners' sections.
    metadata: Metadata,
    effects: Vec<Effect>,
    dated_units: Vec<DatedUnitAdmission>,
    /// The erasure units its receipt row depends on, as raw unit ids: the units of every row it writes and of every row
    /// its decision read ([`ResolvedTransact::bind_receipt_units`]). Its record carries them, so every replica writes
    /// the same receipt row, whose `_units` attachment the family mask redacts once an erase closes any of them.
    receipt_units: BTreeSet<Vec<u8>>,
    write_admission: Option<rtdb_format::event::EventAdmission>,
    /// The firing gate's keyed source retirements, carried only by the frameless refused entry of the firing it
    /// refused with `ReactionSourcesRetired`.
    reaction_retirements: Option<rtdb_fold_persisted::history::ReactionRetirements>,
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    census_moment: Timestamp,
    request: Option<CanonicalRequest>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    adapter_frame: Option<Vec<u8>>,
    /// The Control-signed authority used at the original issuer decision.
    /// Whether its receipt row lies at a place the applying shard does not own, so applying it writes no receipt row
    /// (SHARD-v1 §9 step 2): set only by [`ResolvedTransact::retaining_places`]; false in every record a log holds.
    receipt_elsewhere: bool,
    /// The rows whose armed deadlines in its submit frame lie at a place the applying shard does not own, which applying
    /// it must not arm (SHARD-v2 R12, §4): a cross-shard share carries the whole frame, so each participant arms only
    /// the deadlines of its own rows. Set by the share fold; empty in every record a log holds.
    foreign_deadlines: BTreeSet<rtdb_history::row_deadline::RowAddress>,
    /// The shard applying it, whose partial settles the kept events it carries (SHARD-v2 R44): an event is settled only by
    /// the shard it names as the owner of its row's cell. `None` is home, or an unplaced database's writer. Set only by
    /// [`ResolvedTransact::with_kept_owner`] where a shard folds a share or a global; absent from every record a log holds.
    kept_owner: Option<u32>,
    /// The metadata sections of the entry this record was read from, which staging it again must build alike (Pass B
    /// §3.4): set only by [`EntryBatch::read`]; absent from a record decided here or carried whole by a
    /// cross-shard share.
    appended: Option<MetadataSections>,
}

impl ResolvedTransact {
    /// A single-table ordinary put or delete batch whose effects can be rebound to a later position and system time.
    /// Keep all reads bounded so the judge can validate conflicts purely in memory.
    fn order_independent_row<'a>(&self, request: &'a GuardedWrite) -> Option<&'a TableRef> {
        let receipt = &self.receipt;
        if request.adapter.is_some()
            || crate::time_window::TimeWindow::of(request) != crate::time_window::TimeWindow::OPEN
            || request.window.not_before.is_some() || request.anchor != Place::Home
            || !request.otherwise.is_empty() || !request.then.catalog.is_empty()
            || !matches!(receipt.outcome, Outcome::Then) || receipt.replayed || receipt.erasure.is_some()
            || receipt.adapter.is_some() || receipt.reservation_guard.is_some() || receipt.extension.is_some()
            || !receipt.cancelled_deadlines.is_empty() || receipt.not_after != request.window.not_after
            || !self.metadata.is_empty() || !self.dated_units.is_empty() || self.reaction_retirements.is_some()
            || self.adapter_frame.is_some() || self.receipt_elsewhere || !self.foreign_deadlines.is_empty()
            || self.kept_owner.is_some() || self.appended.is_some()
        {
            return None;
        }
        let table = match request.then.rows.as_slice() {
            [RowEffect::Put { table, rows, if_absent: false }]
                if !rows.is_empty()
                    && self.effects.len() == rows.len()
                    && self.effects.iter().all(|effect| matches!(
                        effect,
                        Effect::Put { table: target, cells, .. }
                            if target == table && cells.contains_key(SystemColumn::WrittenBasis.name())
                    )) =>
            {
                if rows.iter().any(|row| {
                    row.cells.contains_key(rtdb_typed::model::UNITS)
                        || row.cells.values().any(|cell| !matches!(cell, Cell::Value(_)))
                }) {
                    return None;
                }
                table
            }
            [RowEffect::Delete { table, ids, .. }]
                if !ids.is_empty()
                    && self.effects.len() == ids.len()
                    && self.effects.iter().all(|effect| matches!(
                        effect,
                        Effect::Delete { table: target, .. } if target == table
                    )) =>
            {
                table
            }
            _ => return None,
        };
        if db_writer::application_event_table(&self.effects[0]).is_none() || db_writer::typed_data_table(table) {
            return None;
        }
        let guards_ok = request.guards.iter().all(|guard| {
            matches!(guard, Guard::Unchanged(_))
                || matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table)
        });
        let requires_ok = request.requires.iter().all(|guard| {
            matches!(guard, Guard::Version { table: source, valid_at: Some(_), .. } if source == table)
        });
        (guards_ok && requires_ok).then_some(table)
    }

    fn rebind_order(
        &mut self, cut: rtdb_value::coord::TimedCut, now: Timestamp, census_moment: Timestamp,
        valid_times: Option<&[Interval]>,
    ) {
        self.receipt.basis = cut.basis;
        self.receipt.system_time = cut.system_time;
        self.admitted_at = now;
        self.census_moment = census_moment;
        let basis_value = matches!(self.effects.first(), Some(Effect::Put { .. }))
            .then(|| Value::Binary(cut.basis.to_bytes().to_vec()));
        for (index, effect) in self.effects.iter_mut().enumerate() {
            match effect {
                Effect::Put { valid, cells, .. } => {
                    if let Some(updated) = valid_times { *valid = updated[index]; }
                    if let Some(value) = basis_value.as_ref() {
                        cells.insert(SystemColumn::WrittenBasis.name().into(), value.clone());
                    }
                }
                Effect::Delete { valid, .. } => {
                    if let Some(updated) = valid_times { *valid = updated[index]; }
                }
                _ => {}
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn rebind_adapter_order(
        &mut self,
        cut: rtdb_value::coord::TimedCut,
        now: Timestamp,
        census_moment: Timestamp,
        encoded_frame: Vec<u8>,
        from_commit: Interval,
        changes_effect_offsets: &[(usize, usize)],
        index_effect_indices: &[usize],
        appended: Option<MetadataSections>,
    ) {
        let digest = rtdb_typed::submit::batch_digest(&encoded_frame);
        self.receipt.basis = cut.basis;
        self.receipt.system_time = cut.system_time;
        if let Some(rtdb_typed::submit::Evidence::Applied { batch_digest, head, .. }) = &mut self.receipt.adapter {
            *batch_digest = digest;
            *head = rtdb_typed::submit::Head {
                cut: rtdb_value::coord::LogCut {
                    log: rtdb_value::coord::LogId::of(cut.basis.database),
                    through: rtdb_value::coord::Version(cut.basis.position()),
                },
                time: Some(cut.system_time),
            };
        }
        self.admitted_at = now;
        self.census_moment = census_moment;
        self.adapter_frame = Some(encoded_frame);
        self.appended = appended;
        let basis_value = Value::Binary(cut.basis.to_bytes().to_vec());
        for effect in &mut self.effects {
            if let Effect::Put { cells, .. } = effect {
                cells.insert(SystemColumn::WrittenBasis.name().into(), basis_value.clone());
            }
        }
        for &index in index_effect_indices {
            if let Some(Effect::Put { valid, .. }) = self.effects.get_mut(index) {
                *valid = from_commit;
            }
        }
        let new_pos_bytes = cut.basis.position().to_be_bytes();
        for &(index, pos_offset) in changes_effect_offsets {
            if let Some(Effect::Put { valid, cells, .. }) = self.effects.get_mut(index) {
                *valid = from_commit;
                if let Some(Value::Binary(bytes)) = cells.get_mut("_id") {
                    bytes[pos_offset..pos_offset + 8].copy_from_slice(&new_pos_bytes);
                }
            }
        }
    }

    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (&self.receipt.key, self.admitted_at, self.fingerprint)
    }

    /// The recorded instant that weights this batch's census deltas.
    pub fn census_moment(&self) -> Timestamp { self.census_moment }

    pub fn canonical_request(&self) -> Option<&CanonicalRequest> { self.request.as_ref() }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, CanonicalRequest::anchor) }

    pub fn adapter_frame(&self) -> Option<&[u8]> { self.adapter_frame.as_deref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    /// The firing gate's keyed source retirements this refused record carries.
    pub fn reaction_retirements(&self) -> Option<&rtdb_fold_persisted::history::ReactionRetirements> {
        self.reaction_retirements.as_ref()
    }

    /// The write admission committed with this record's application events, if it carries any.
    pub fn write_admission(&self) -> Option<&rtdb_format::event::EventAdmission> { self.write_admission.as_ref() }

    pub(crate) fn text_erase(&self) -> Option<&rtdb_fold_persisted::sections::TextEraseCorrections> {
        self.appended.as_ref()?.text_erase.as_ref()
    }



    pub(crate) fn text_writes(&self) -> Option<&rtdb_fold_persisted::sections::TextWriteUpdates> {
        self.appended.as_ref()?.text_writes.as_ref()
    }

    /// The payload-free addresses of the row events this record's commit wrote, with the writer receipts its coordinator signed
    /// (SHARD-v2 R61): the whole commit's on a decided record, the share holder's own rows' on a share or an adopted copy.
    pub fn row_addresses(&self) -> Option<&rtdb_fold_persisted::sections::RowAddresses> {
        self.appended.as_ref()?.row_addresses.as_ref()
    }

    /// What it changes beyond its rows: its definitions, scoped hold and control edits.
    pub fn metadata(&self) -> &Metadata { &self.metadata }

    /// The rows it removes, whose row deadlines end with it ([`db_writer::row_removals`]).
    pub fn row_removals(&self) -> rtdb_row_deadlines::RowRemovals {
        let cut = Cut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        db_writer::row_removals(cut, &self.metadata, &self.effects)
    }



    /// Whether this resolved branch carries an R114 definition, drop or named global edit.
    pub fn carries_r114_global(&self) -> bool {
        !self.metadata.defines().is_empty() || self.metadata.sets_globals()
    }

    /// The placement classes it declares (SHARD-v1 §7): what a shard other than home folds into its table catalog when
    /// it applies this transaction as home's global record (V6), keying and routing the tables' rows by them from then on.
    pub fn declared_placements(&self) -> BTreeMap<TableRef, rtdb_value::id::PlacementClass> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Place { table, placement } => Some((table.clone(), placement.clone())),
            _ => None,
        }).collect()
    }


    /// Whether applying it writes no receipt row, its anchor place lying outside the shard that applies it.
    pub fn receipt_elsewhere(&self) -> bool { self.receipt_elsewhere }

    /// This record applied by shard `owner`, which settles only the kept events whose row's cell it owns (SHARD-v2 R44).
    pub fn with_kept_owner(mut self, owner: u32) -> Self {
        self.kept_owner = Some(owner);
        self
    }

    /// The shard whose partial the kept events this record carries settle into when it applies them: home where unset.
    pub(crate) fn kept_owner(&self) -> u32 {
        self.kept_owner.unwrap_or(HOME_OWNER)
    }

    /// The rows its puts and deletes write; a put without an `_id` is refused.
    pub fn written_rows(&self) -> Result<BTreeSet<(TableRef, EntityId)>> {
        self.effects.iter().filter_map(|effect| match effect {
            Effect::Put { table, cells, .. } => Some(cells.get("_id")
                .ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ROW, "A put has no _id"))
                .and_then(|id| id.entity_id())
                .map(|id| (table.clone(), id))),
            Effect::Delete { table, id, .. } | Effect::DeletePlaced { table, id, .. } => Some(Ok((table.clone(), id.clone()))),
            Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. }
            | Effect::CountGroup { .. } | Effect::Place { .. }
            | Effect::CensusIndex { .. } | Effect::FamilyErase { .. } | Effect::FoldExpired { .. }
            | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
        }).collect()
    }

    /// Whether it changes anything other than individual rows: an erase, a placement class or its metadata.
    pub fn has_non_row_writes(&self) -> bool {
        !self.metadata.is_empty()
            || self.effects.iter().any(|effect| matches!(effect, Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. }
                | Effect::FamilyErase { .. } | Effect::Place { .. }
                | Effect::BindingPremise { .. } | Effect::LineageAttach(_)))
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    /// The exact protection generations purged by the committed arm, to publish with its family closure.
    pub fn purged_generations(&self) -> Result<rtdb_value::unit_digest::PurgedGenerations> {
        let Some(rtdb_typed::submit::Evidence::Applied { branch, erasures, .. }) = &self.receipt.adapter else {
            return Ok(Default::default());
        };
        if erasures.is_empty() { return Ok(Default::default()); }
        let request = self.request.as_ref().ok_or_else(invalid_record)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
        let ops = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        Ok(rtdb_typed::generation_floor::purged_generations(ops))
    }

    pub fn with_extension(mut self, extension: Option<Vec<u8>>) -> Self {
        self.receipt.extension = extension;
        self
    }

    pub fn receipt(&self) -> &Receipt { &self.receipt }

    /// The write admission carried by the committed transaction entry.
    pub(crate) fn into_write_admission(self) -> Option<rtdb_format::event::EventAdmission> {
        self.write_admission
    }

    pub fn tx_key(&self) -> TxKey {
        TxKey { namespace: self.receipt_namespace, key: self.receipt.key.clone() }
    }

    pub fn immediate_clear_cut(&self) -> Option<Cut> {
        (self.receipt.erasure.is_none()
            && self.receipt_namespace.is_none()
            && matches!(self.receipt.outcome, Outcome::Then | Outcome::Otherwise { .. } | Outcome::Refused { .. }))
            .then_some(Cut { basis: self.receipt.basis, system_time: self.receipt.system_time })
    }

    pub fn receipt_namespace(&self) -> Option<[u8; 32]> { self.receipt_namespace }
}

/// The recorded, definite refusal of a firing some of whose sources retired: the client re-evaluates the rest.
pub fn firing_sources_retired() -> Anomaly {
    Anomaly::from_code(rtdb_value::error::Kind::Conflict(rtdb_value::error::ConflictKind::ReactionSourcesRetired).code(),
        "A source of the reaction firing is no longer authorized; re-evaluate the remaining sources")
}

fn feature_required(feature: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FEATURE_REQUIRED, format!("Required feature {feature} is unavailable"))
}

#[cfg(test)]
mod tests;
