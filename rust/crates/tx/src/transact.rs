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
mod valid_time;
pub use valid_time::{ValidTime, ValidTimeBound};
use prost::Message as _;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

mod adapter_resolve;
pub use adapter_resolve::erasure::retained_hold_versions;
pub mod answer_replay;
pub use adapter_resolve::{
    ADAPTER_RECEIPT_RETENTION, OwnsTablePlace, WitnessPart, adapter_receipt_retention, indexed_guard_part, judge_unchanged_witness_parts,
    judge_witness_parts, live_witness, witness_part, witness_part_for_tables,
};
pub use rtdb_index::footprint::Use;
mod candidate;
mod fences;
pub use fences::{FenceAdmission, FenceGate, FencePremises};
mod outcome;
pub(crate) use outcome::{adapter_refusal, adapter_refusal_of};
mod unique_claims;
pub use unique_claims::{UniqueClaim, UniqueClaims};
pub(crate) mod decide;
mod entry;
pub use entry::{Metadata, MetadataSections};
pub mod db_writer;
pub use db_writer::{Effect, HeadState};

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
pub use receipts::{Lookup, read_until};
pub use adapter_resolve::{probe_descendant_binding_at_owner, probe_single_log_descendant_bindings};
pub(crate) mod state;
pub use state::{
    Applied, PreparedAppend, Resolved, TransactState, read_keys_for_write,
};
pub mod system_tables;

pub use frame::{Decision, Frame, GrantedTime, TxKey};

pub enum LiveWitness {
    Stable { expiry: Option<Timestamp> },
    Invalidated,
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

/// Access to guarded evidence for a request whose ordered reader opens its seals.
#[derive(Clone)]
pub(crate) struct GuardOpening {
    database: uuid::Uuid,
    keys: Arc<dyn rtdb_keys::tokens::TokenKeyRing>,
    answers: Arc<dyn AnswerHolds>,
}

impl std::fmt::Debug for GuardOpening {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("GuardOpening").field("database", &self.database).finish_non_exhaustive()
    }
}

/// An `rtdb.data.v1` typed-table submission carried as its own typed arm on [`GuardedWrite`],
/// separate from ordinary row/catalog operations.
#[derive(Clone, Debug)]
pub struct AdapterSubmission {
    pub principal: [u8; 32],
    pub(crate) span: Option<Span>,
    pub submit: rtdb_typed::submit::Submit,
    pub(crate) edep_stamp: Option<u64>,
    pub(crate) edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
    pub(crate) fences: FencePremises,
    pub(crate) tenancy_claims: Vec<rtdb_typed::tenancy::TenancyClaim>,
    pub(crate) tenancy_predecessor: Option<(HeadState, Basis)>,
    /// Ordered enrollment evidence supplied by an owner of a placed database.
    pub(crate) fence_gate: Option<FenceGate>,
    pub(crate) fence_admission: Option<FenceAdmission>,
    pub(crate) fence_read_count: Option<u64>,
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
    pub(crate) owner_settlements: Option<std::collections::BTreeMap<rtdb_format::log_record::shard::ShardId, OwnerSettlement>>,
    /// Request-local authority, excluded from its canonical bytes.
    pub(crate) visibility: rtdb_value::labels::DecisionVisibility,
    /// Opened by the writer's token key port. Canonical request bytes contain
    /// the received seals and exclude this request-local evidence.
    pub(crate) guard_opening: Option<GuardOpening>,
    pub(crate) witnesses: std::collections::BTreeMap<Vec<u8>, Result<rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>>>,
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
    pub(crate) binding_retirement: Option<rtdb_fold_persisted::ledger::retirement::RetirementWindows>,
    pub(crate) binding_adoption: Option<Arc<rtdb_typed::erase::binding::AdoptionEvidence>>,
    /// A complete family hold cut, prepared by the ordered writer and excluded from canonical bytes.
    pub(crate) hold_family: Option<Arc<[rtdb_typed::submit::FamilyHoldVersion]>>,
}

/// What one owner of a database of shards releases when a staged publication commits (SHARD-v2 R37, R57 §7): the edit of its own
/// staging root, built at the root it held from the parts it holds of the publication, and the units those parts carry, which
/// its install judges against the closures folded at the granted predecessor (R56 K9, K10).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OwnerSettlement {
    pub edit: rtdb_fold_persisted::history::StagingRootEdit,
    pub units: std::collections::BTreeSet<rtdb_value::unit_digest::UnitDigest>,
    /// Keep each protected part's own evidence when the held parts have different decision predecessors.
    pub staged_units: Vec<StagedUnitFoldSet>,
    /// The admitted reader-scope token of each part this owner holds (SHARD-v2 R64), `None` for a part staged without one. The
    /// owner's grant judges them against the request's effective token: a token no held part carries is never accepted.
    pub staged_tokens: std::collections::BTreeSet<Option<rtdb_value::labels::ReaderScopeToken>>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StagedUnitFoldSet {
    pub units: std::collections::BTreeSet<rtdb_value::unit_digest::UnitDigest>,
    /// Absent on a part from before decision fold sets were persisted.
    pub decision_fold_set: Option<rtdb_fold_persisted::history::StagedFoldSet>,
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
            use rtdb_value::error::{ConflictKind, Kind, ReservationLimit, ReservationStock};

            let stock = match exhaustion.stock {
                ReservationStock::Count => "count",
                ReservationStock::LeaseTime => "lease time",
            };
            let limit = match exhaustion.limit {
                ReservationLimit::HolderLabel => "holder label",
                ReservationLimit::Tier => "database tier",
            };
            Anomaly::from_code(
                Kind::Conflict(ConflictKind::ReservationStockExhausted(exhaustion)).code(),
                format!("Reservation {stock} exceeds the {limit} limit"),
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

/// The refusal of a reservation ticket, turn or deciding conflict of `database` from an incarnation the in-place restore whose
/// marker is `marker`, at the cut `cap` (time `cap_time`), ended (SHARD-v2 R60 §3): [`crate::errors::RESERVATION_RESTORED`],
/// naming the marker and the cut as an undone position's refusal does.
pub fn reservation_restored(database: [u8; 16], marker: u64, cap: u64, cap_time: Option<i64>) -> Anomaly {
    Anomaly::undone_by(
        crate::errors::RESERVATION_RESTORED, "The reservation belongs to an incarnation an in-place restore ended",
        database, marker, cap, cap_time,
    )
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
    pub shard: rtdb_format::log_record::shard::ShardId,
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
    /// The place the request's receipt is anchored at (SHARD-v1 §11 F8), `Home` unless it names one. Its canonical
    /// encoding carries an anchor place ahead of the payload, so a home request keeps its bytes.
    pub anchor: Place,
}

/// The code an anchored request is refused with where only an ordinary transaction may anchor its receipt.
pub const ANCHOR_UNSUPPORTED: &str = "rtdb.place/anchor-unsupported";

/// Precedes an anchored request's canonical encoding, followed by its anchor place's 4 bytes. Its first byte, `0xff`,
/// names wire type 7, which no protobuf key takes, so no `rtdb.tx.GuardedWrite` encoding begins with it.
const ANCHOR_CANONICAL: &[u8] = b"\xffrtdb.place.anchor.v1\0";
const EDEP_CANONICAL: &[u8] = b"\xffrtdb.edep.v1\0";

/// Custody of the authenticated address presented by an answer guard.
#[async_trait::async_trait]
pub trait AnswerHolds: Send + Sync {
    async fn redeem(&self, handle: rtdb_index::read_token::AnswerHandle) -> Result<bytes::Bytes>;
}

#[async_trait::async_trait]
impl AnswerHolds for rtdb_unit_store::held_answers::HeldAnswers {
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
    let body_handle = AnswerHandle::from_body(handle.position, &held);
    rtdb_typed::recorded_answer::RecordedAnswer::open_recorded(body_handle, &held, &recipe)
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
                let opened = tokens::open_derived_witness(database, keys, sealed).await;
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
    /// Bind an opaque client stamp to an ordered typed decision and its retries.
    pub fn with_edep_stamp(mut self, stamp: Option<u64>) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.edep_stamp = stamp;
        Ok(self)
    }

    /// Bind an admitted structured stamp to a typed decision and its canonical retries.
    pub fn with_edep_cover(mut self, cover: Option<rtdb_history::edep::EdepCoverStamp>) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.edep_cover = cover;
        Ok(self)
    }

    pub fn with_fence_premises(mut self, fences: FencePremises) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.fences = fences;
        Ok(self)
    }

    pub fn with_tenancy_claims(mut self, claims: Vec<rtdb_typed::tenancy::TenancyClaim>) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.tenancy_claims = claims;
        Ok(self)
    }

    pub fn has_tenancy_claims(&self) -> bool {
        self.adapter.as_ref().is_some_and(|adapter| !adapter.tenancy_claims.is_empty())
    }

    pub fn seats_tenancy(&self) -> bool {
        self.adapter_submit().is_some_and(|(_, submit)| submit.tenancy_edits().next().is_some())
    }

    pub fn reads_tenancy(&self, head: &HeadState) -> bool {
        self.adapter.as_ref().is_some_and(|adapter| !adapter.tenancy_claims.is_empty()
            || adapter.submit.rows().into_iter().any(|(table, _)| head.snapshot().tenancy_namespace(&table.table_ref()).is_some()))
    }

    /// The complete ordered tenancy edition at Home for a coordinator that owns a partial edition.
    pub fn with_tenancy_predecessor(mut self, head: HeadState, before: Basis) -> Result<Self> {
        self.adapter.as_mut().ok_or_else(invalid_record)?.tenancy_predecessor = Some((head, before));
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
        let adapter = self.adapter.as_ref()?;
        Some((rtdb_typed::fence::FenceNamespace::of_principal(adapter.principal), adapter.fence_read_count?))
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
            adapter.tenancy_claims.extend_from_slice(part.tenancy_claims());
        }
        Ok(self)
    }
    /// The reader-scope token the caller was admitted under (SHARD-v2 R64), `None` for the least clearance.
    pub fn reader_scope_token(&self) -> Option<rtdb_value::labels::ReaderScopeToken> {
        self.adapter.as_ref().and_then(|adapter| adapter.visibility.reader_scope_token())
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

    pub fn span_waiter(&self) -> Option<[u8; 32]> {
        self.adapter.as_ref().and_then(|submission| {
            matches!(submission.span, Some(Span::Requested)).then_some(submission.principal)
        })
    }

    pub fn admit_span(&mut self, grant: SpanGrant) {
        if let Some(submission) = &mut self.adapter {
            debug_assert_eq!(submission.principal, grant.principal);
            submission.span = Some(Span::Admitted(grant.ticket));
        }
    }

    pub fn span_grant(&self) -> Option<SpanGrant> {
        let submission = self.adapter.as_ref()?;
        let Some(Span::Admitted(ticket)) = submission.span else { return None };
        Some(SpanGrant { principal: submission.principal, ticket })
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
        let intent = visibility.bind_submit_fingerprint(crate::publication::publish_intent(manifest, tail, submit.within));
        Self::typed_request(principal, submit, Some((manifest, intent)), visibility)
    }

    /// Publish receives clearance only when its admitted token agrees with every staged part.
    pub fn restrict_to_staged_reader_scope<'a>(mut self, parts: impl IntoIterator<Item = &'a crate::publication::Part>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            let token = adapter.visibility.reader_scope_token();
            if parts.into_iter().any(|part| part.reader_scope_token() != token) {
                adapter.visibility = adapter.visibility.clone().with_reader_scope_token(None);
            }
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

    /// This publication settled by each owner that holds parts of it, `settlements` naming every one (SHARD-v2 R37, R57 §7):
    /// the one `Xact` of a database of shards installs each owner's edit in that owner's share. Each edit releases stock.
    pub fn settle_publication_across(
        mut self, settlements: std::collections::BTreeMap<rtdb_format::log_record::shard::ShardId, OwnerSettlement>,
    ) -> Result<Self> {
        let submission = self.adapter.as_mut()
            .filter(|submission| submission.publication_manifest.is_some() && submission.publication_settlement.is_none())
            .ok_or_else(invalid_record)?;
        if settlements.is_empty()
            || settlements.values().any(|owner| owner.edit.next.charged_bytes() >= owner.edit.predecessor.charged_bytes())
        {
            return Err(invalid_record());
        }
        submission.owner_settlements = Some(settlements);
        Ok(self)
    }

    /// This publication, prepared across owners, settled by `owner` alone: every part it publishes lives at `owner`, which also
    /// decides it, so its one settlement is the deciding owner's own, judged at the decision's view as at N = 1 (SHARD-v2 R37).
    pub fn settle_at_owner(mut self, owner: rtdb_format::log_record::shard::ShardId) -> Result<Self> {
        let submission = self.adapter.as_mut().ok_or_else(invalid_record)?;
        let settlements = submission.owner_settlements.take().ok_or_else(invalid_record)?;
        let mut owners = settlements.into_iter();
        let (Some((held, settlement)), None) = (owners.next(), owners.next()) else { return Err(invalid_record()) };
        if held != owner {
            return Err(invalid_record());
        }
        submission.publication_settlement = Some(settlement.edit);
        Ok(self)
    }

    /// Each owner's settlement of the publication this request publishes across the owners of a database of shards, `None`
    /// where it settles at one owner or publishes nothing staged ([`Self::settle_publication_across`]).
    pub fn owner_settlements(&self) -> Option<&std::collections::BTreeMap<rtdb_format::log_record::shard::ShardId, OwnerSettlement>> {
        self.adapter.as_ref().and_then(|adapter| adapter.owner_settlements.as_ref())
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
                principal, span: None, submit, edep_stamp: None, edep_cover: None, work: None, publication_manifest, publication_intent, publication_settlement: None,
                fences: FencePremises::default(), tenancy_claims: Vec::new(), tenancy_predecessor: None, fence_gate: None, fence_admission: None, fence_read_count: None,
                publication_live_until: None, owner_settlements: None,
                staged_unchanged: Default::default(), staged_absent: Default::default(), visibility,
                guard_opening: None, witnesses: Default::default(), answers: Default::default(), owner_judgments: Default::default(), owner_indexed_guards: Default::default(), owner_kept: None,
                turn: Default::default(), unique_claims: None, closed_ancestors: false, binding_retirement: None, binding_adoption: None, hold_family: None,
            }),
            request_digest: None,
            request_memory: None, anchor: Default::default(),
        }
    }

    pub fn with_binding_retirement(mut self, windows: Option<rtdb_fold_persisted::ledger::retirement::RetirementWindows>) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.binding_retirement = windows;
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

    /// The ordered reader opens the seals for each guard round of this request.
    pub fn with_guard_opening(
        mut self, database: uuid::Uuid, keys: Arc<dyn rtdb_keys::tokens::TokenKeyRing>, answers: Arc<dyn AnswerHolds>,
    ) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.guard_opening = Some(GuardOpening { database, keys, answers });
        }
        self
    }

    pub async fn open_guard_round(&mut self, round: GuardRound) {
        if let Some(adapter) = &mut self.adapter
            && let Some(opening) = adapter.guard_opening.clone()
        {
            open_adapter_guards(adapter, opening.database, opening.keys.as_ref(), opening.answers.as_ref(), Some(round)).await;
        }
    }

    /// The authenticated witness for this seal, if it opened.
    pub fn opened_witness(&self, sealed: &[u8]) -> Option<&rtdb_index::witness::WitnessEvidence<WitnessSelection, SummaryWitness>> {
        self.adapter.as_ref()?.witnesses.get(sealed)?.as_ref().ok()
    }

    /// Records the owners' selection of the indexed guard `predicate` at basis `since`, which the decision takes in place of
    /// selecting at its own head (SHARD-v2 R43).
    pub fn with_owner_indexed_guard(
        mut self, predicate: rtdb_typed::filter::Predicate, since: Option<rtdb_value::coord::Version>,
        selection: std::result::Result<rtdb_typed::submit::IndexedGuardSelection, rtdb_typed::submit::IndexedGuardError>,
    ) -> Self {
        if let Some(adapter) = &mut self.adapter {
            adapter.owner_indexed_guards.insert((predicate, since), selection);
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
                || adapter.submit.fit_condition().is_some()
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

    pub fn canonical_request(&self) -> Result<CanonicalRequest> {
        let payload = crate::family::request::guarded_write(self).encode_to_vec();
        let payload = match self.adapter.as_ref() {
            Some(adapter) => {
                let submit = &adapter.submit;
                let payload = crate::typed::sliced::qualify(submit.all_ops(), payload);
                let fallback = submit.alternative.as_ref().map_or(&[][..], |arm| arm.on_false.as_slice());
                crate::typed::tenancy::seat_bytes(&submit.ops, fallback, payload)
            }
            None => payload,
        };
        let payload = cover_payload(payload, self.adapter.as_ref().and_then(|submission| submission.edep_cover.as_ref()))?;
        let payload = stamp_payload(payload, self.adapter.as_ref().and_then(|submission| submission.edep_stamp));
        Ok(CanonicalRequest(match self.anchor {
            Place::Home => payload,
            Place::At(place) => [ANCHOR_CANONICAL, place.as_slice(), payload.as_slice()].concat(),
        }))
    }

    /// Decode a request captured by an input log. The caller still resolves it
    /// at the writer's ordered prefix with the route's verified authority.
    pub fn decode_canonical_request(bytes: &[u8]) -> Result<Self> {
        let (anchor, payload) = split_anchor(bytes);
        let (stamp, payload) = split_edep(payload)?;
        let (cover, payload) = split_cover(payload)?;
        let (seats, payload) = crate::typed::tenancy::open_seats(payload).ok_or_else(invalid_record)?;
        let (sliced, payload) = crate::typed::sliced::open(payload).ok_or_else(invalid_record)?;
        let mut request = crate::family::proto::GuardedWrite::decode(payload)
            .map_err(|error| Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.to_string()))
            .and_then(|message| crate::family::request::guarded_write_of(message).map_err(|error| {
                Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, error.message.unwrap_or_default())
            }))?;
        request.anchor = anchor;
        if let Some(adapter) = &mut request.adapter {
            let submit = &mut adapter.submit;
            seats.restore(&mut submit.ops, submit.alternative.as_mut().map(|arm| &mut arm.on_false)).ok_or_else(invalid_record)?;
            let ops = submit.ops.iter_mut().chain(submit.alternative.iter_mut().flat_map(|branch| &mut branch.on_false));
            crate::typed::sliced::restore(ops, sliced).ok_or_else(invalid_record)?;
        }
        if stamp.is_some() {
            request = request.with_edep_stamp(stamp)?;
        }
        if cover.is_some() {
            request = request.with_edep_cover(cover)?;
        }
        validate_key(&request.key)?;
        if request.canonical_request()?.as_bytes() != bytes {
            return Err(Anomaly::from_code(crate::errors::TRANSACTION_ENCODING, "The logged transaction request is not canonical"));
        }
        Ok(request)
    }

    /// The bytes the batch is admitted against `U` with: the length of its canonical encoding.
    pub fn admission_bytes(&self) -> Result<u64> {
        if let Some((_, submit)) = self.adapter_submit() {
            submit.validate_unit_ids()?;
        }
        Ok(u64::try_from(self.canonical_request()?.as_bytes().len()).unwrap_or(u64::MAX))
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

fn split_edep(bytes: &[u8]) -> Result<(Option<u64>, &[u8])> {
    let Some(stamped) = bytes.strip_prefix(EDEP_CANONICAL) else { return Ok((None, bytes)); };
    let (stamp, payload) = stamped.split_first_chunk().ok_or_else(invalid_record)?;
    Ok((Some(u64::from_be_bytes(*stamp)), payload))
}

fn stamp_payload(payload: Vec<u8>, stamp: Option<u64>) -> Vec<u8> {
    match stamp {
        Some(stamp) => [EDEP_CANONICAL, &stamp.to_be_bytes(), payload.as_slice()].concat(),
        None => payload,
    }
}

const EDEP_COVER_CANONICAL: &[u8] = b"\xffrtdb.edep-cover.v1\0";

fn split_cover(bytes: &[u8]) -> Result<(Option<rtdb_history::edep::EdepCoverStamp>, &[u8])> {
    use rtdb_fold_persisted::history::edep_cover::EdepCoverSection;
    use rtdb_value::schema::Schema;

    let Some(stamped) = bytes.strip_prefix(EDEP_COVER_CANONICAL) else { return Ok((None, bytes)); };
    let (length, rest) = stamped.split_first_chunk().ok_or_else(invalid_record)?;
    let (encoded, payload) = rest.split_at_checked(u32::from_be_bytes(*length) as usize).ok_or_else(invalid_record)?;
    Ok((Some(EdepCoverSection::try_decode(encoded)?.0), payload))
}

fn cover_payload(payload: Vec<u8>, stamp: Option<&rtdb_history::edep::EdepCoverStamp>) -> Result<Vec<u8>> {
    use rtdb_fold_persisted::history::edep_cover::EdepCoverSection;
    use rtdb_value::schema::Schema;

    let Some(stamp) = stamp else { return Ok(payload); };
    let encoded = EdepCoverSection(stamp.clone()).encode()?;
    let length = u32::try_from(encoded.len()).map_err(|_| invalid_record())?;
    Ok([EDEP_COVER_CANONICAL, &length.to_be_bytes(), &encoded, &payload].concat())
}

/// A [`GuardedWrite`]'s canonical encoding, as its logs record it, digests cover it
/// and peers forward it inside [`peer`]'s encoding. [`GuardedWrite::decode_canonical_request`] decodes it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CanonicalRequest(Vec<u8>);

impl CanonicalRequest {
    /// The place the request anchored its receipt at.
    pub fn anchor(&self) -> Place { split_anchor(&self.0).0 }

    fn payload(&self) -> Result<&[u8]> {
        let payload = split_cover(split_edep(split_anchor(&self.0).1)?.1)?.1;
        let (_, payload) = crate::typed::tenancy::open_seats(payload).ok_or_else(invalid_record)?;
        crate::typed::sliced::open(payload).map(|(_, payload)| payload).ok_or_else(invalid_record)
    }
    fn edep_stamp(&self) -> Result<Option<u64>> { Ok(split_edep(split_anchor(&self.0).1)?.0) }
    fn edep_cover(&self) -> Result<Option<rtdb_history::edep::EdepCoverStamp>> {
        Ok(split_cover(split_edep(split_anchor(&self.0).1)?.1)?.0)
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
    pub prepare: Option<rtdb_typed::model::StageLease>,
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
    /// The coordinator's public Xact opening, carried by the receipt's protobuf and its copies.
    #[serde(skip)]
    pub xact_opening: Option<rtdb_history::certificate::XactOpening>,
    /// The deadlines ended by this ordinary or internal transaction's removal effects.
    #[serde(default)]
    pub cancelled_deadlines: Vec<rtdb_typed::submit::CancelledDeadline>,
    /// The retry-ledger retention horizon (`not_after`) under which this receipt is retained.
    pub not_after: Option<Timestamp>,
}

pub const LINEARIZABLE: &str = "linearizable";
pub const RELATIVE_VALID_TIME: &str = "transact.relative-valid-time";
pub const COUNT_RANGE_CONSTRAINT: &str = "declare.constraint.count-range";
pub const GROUPED_COUNT_CONSTRAINT: &str = "declare.constraint.grouped-count";
use crate::transaction_api::{REQUIREMENT_FAILED, TIMED_TRANSACT, TRANSACT_REQUIRES};

#[derive(Clone, Copy)]
pub struct ScopedTransact<'a> {
    pub receipt_namespace: [u8; 32],
    pub labels: &'a LabelScope,
}

/// A transaction as its log carries it: its entry's `TxBatch` section embeds it, a cross-shard share carries it whole,
/// both as the tx outcome/retry family's `rtdb.tx.TransactionRecord` message ([`TransactionRecord::encode`]).
#[derive(Debug)]
pub enum TransactionRecord {
    Tx(ResolvedTransact),
}

/// `table`'s placement class: the one the transaction declared, else `head`'s.
fn class_of(
    declared: &BTreeMap<TableRef, rtdb_value::id::PlacementClass>, head: &HeadState, table: &TableRef,
) -> rtdb_value::id::PlacementClass {
    declared.get(table).cloned().unwrap_or_else(|| head.snapshot().placement(table).clone())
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

/// What a shard keeps of a transaction it re-applies (SHARD-v2 R57 §3): a row is kept by its cell, which one owner holds at
/// a cut; the aggregate deltas a row's erase counts follow the row's cell, into the partial of the shard that owns it; copies of
/// a logical place's state (its router generations) are kept by every owner of the place, each its own (§3).
pub trait Owns {
    /// Whether the row at `cell` is kept.
    fn cell(&self, cell: RowCell) -> bool;

    /// Whether this shard keeps its copy of the state of `place`: it owns a cell of it. Every owner of a place keeps a copy
    /// of each router generation of it (SHARD-v2 R57 §3: a router is per (table, place, owner)).
    fn copy(&self, place: Place) -> bool;

    /// Whether evidence for a place aggregate is in this shard's partial of `place`.
    fn partial_place(&self, place: Place) -> bool;

    /// Whether the aggregate delta the row at `cell` counts (a kept count) is this shard's partial: the shard that owns the row's
    /// cell, so an owner's delta is counted once, in its own partial (SHARD-v2 R57 §3.1).
    fn partial(&self, cell: RowCell) -> bool { self.cell(cell) }

    /// Whether a row local to `shard`, which no placement routes, is kept: an escrowed bound's block (SHARD-v2 R59), which lies at the
    /// shard its key names ([`crate::typed::bound_places`]).
    fn shard_local(&self, shard: rtdb_format::log_record::shard::ShardId) -> bool;
}

/// The cells `shard` owns by `placement` at its version.
pub struct OwnedBy<'a> {
    pub placement: &'a rtdb_fold_persisted::history::ShardPlacement,
    pub shard: rtdb_format::log_record::shard::ShardId,
}

impl Owns for OwnedBy<'_> {
    fn cell(&self, cell: RowCell) -> bool { self.placement.owner(cell).shard == self.shard }

    fn copy(&self, place: Place) -> bool { self.placement.owner_shards(place).contains(&self.shard) }

    fn partial_place(&self, place: Place) -> bool { self.copy(place) }

    fn shard_local(&self, shard: rtdb_format::log_record::shard::ShardId) -> bool {
        crate::typed::bound_places::block_holder(self.placement, shard) == self.shard
    }
}

/// An [`Owns`] over places alone, for a placement in which no place is split: a row is kept where its place is.
pub struct ByPlace<F>(F);

impl<F: Fn(Place) -> bool> ByPlace<F> {
    pub fn new(owns: F) -> Self { Self(owns) }
}

impl<F: Fn(Place) -> bool> Owns for ByPlace<F> {
    fn cell(&self, cell: RowCell) -> bool { (self.0)(cell.place()) }

    fn copy(&self, place: Place) -> bool { (self.0)(place) }

    fn partial_place(&self, place: Place) -> bool { (self.0)(place) }

    /// A placement of whole places names no shard: the owner of `Home` holds the rows local to any, as one owner holds them all.
    fn shard_local(&self, _: rtdb_format::log_record::shard::ShardId) -> bool { (self.0)(Place::Home) }
}

/// What `owns` keeps of the text evidence of `place` (SHARD-v2 R57 §3.1): none where it holds no partial of the place, the
/// whole evidence where one shard owns the place, and, where several do, the records of the rows at its own cells, which fold
/// into its own partial.
fn keep_text_evidence(
    placement: &rtdb_fold_persisted::history::ShardPlacement, owns: &impl Owns, place: Place,
) -> rtdb_fold_persisted::sections::TextEvidenceShare {
    use rtdb_fold_persisted::sections::TextEvidenceShare;
    if !owns.partial_place(place) { return TextEvidenceShare::Nothing; }
    if placement.is_split(place) { TextEvidenceShare::Cells } else { TextEvidenceShare::Whole }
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
    receipt_namespace: Option<[u8; 32]>,
    admitted_at: Timestamp,
    commit_ts: Timestamp,
    request: Option<CanonicalRequest>,
    /// The encoded submit frame of an adapter submission, which its record carries beside the transaction.
    adapter_frame: Option<Vec<u8>>,
    /// Whether its receipt row lies at a place the applying shard does not own, so applying it writes no receipt row
    /// (SHARD-v1 §9 step 2): set only by [`ResolvedTransact::retaining_places`]; false in every record a log holds.
    receipt_elsewhere: bool,
    /// The rows whose armed deadlines in its submit frame lie at a place the applying shard does not own, which applying
    /// it must not arm (SHARD-v2 R12, §4): a cross-shard share carries the whole frame, so each participant arms only
    /// the deadlines of its own rows. Set only by [`log_entry::share_for`]; empty in every record a log holds.
    foreign_deadlines: BTreeSet<rtdb_history::row_deadline::RowAddress>,
    /// The shard applying it, whose partial settles the kept events it carries (SHARD-v2 R44): an event is settled only by
    /// the shard it names as the owner of its row's cell. `None` is home, or an unplaced database's writer. Set only by
    /// [`ResolvedTransact::with_kept_owner`] where a shard folds a share or a global; absent from every record a log holds.
    kept_owner: Option<rtdb_format::log_record::shard::ShardId>,
    /// The metadata sections of the entry this record was read from, which staging it again must build alike (Pass B
    /// §3.4): set only by [`TransactionRecord::from_entry`]; absent from a record decided here or carried whole by a
    /// cross-shard share.
    appended: Option<MetadataSections>,
}

impl ResolvedTransact {
    /// The ordered admission uses the request key, writer clock and canonical fingerprint.
    pub fn admission(&self) -> (&[u8], Timestamp, [u8; 32]) {
        (&self.receipt.key, self.admitted_at, self.fingerprint)
    }

    /// The batch's recorded keeper-witnessed commit timestamp, weighting census moments.
    pub fn commit_ts(&self) -> Timestamp { self.commit_ts }

    pub fn canonical_request(&self) -> Option<&CanonicalRequest> { self.request.as_ref() }

    /// The denial is a terminal typed receipt and needs its owner's receipt share even when it has no row effects.
    pub fn is_recorded_total_bound_refusal(&self) -> bool {
        recorded_total_bound_refusal(&self.receipt)
    }

    /// A definitive fence claim refusal needs a receipt share at its anchor.
    pub fn is_recorded_fence_refusal(&self) -> bool {
        use rtdb_typed::submit::{Evidence, Refusal};
        matches!(&self.receipt.adapter, Some(Evidence::Refused(Refusal::Fence(_))))
    }

    /// The place its receipt row is anchored at: the one its request named, else `Home`.
    pub fn anchor(&self) -> Place { self.request.as_ref().map_or(Place::Home, CanonicalRequest::anchor) }

    pub fn adapter_frame(&self) -> Option<&[u8]> { self.adapter_frame.as_deref() }

    pub fn effects(&self) -> &[Effect] { &self.effects }

    pub(crate) fn text_erase(&self) -> Option<&rtdb_fold_persisted::sections::TextEraseCorrections> {
        self.appended.as_ref()?.text_erase.as_ref()
    }

    /// Attaches the correction authenticated by this owner's ordered share before replay.
    /// This share with the closure of `units` a scoped erase carries to its participant (SHARD-v2 §5.1 K6): folded at the
    /// share's version, atomically with its writes. A share that already carries a closure is refused: a coordinator closes
    /// once, in each participant's share.
    pub fn with_closure(mut self, units: &[[u8; 32]]) -> Result<Self> {
        if units.is_empty() || self.effects.iter().any(|effect| matches!(effect, Effect::Closure { .. })) {
            return Err(invalid_record());
        }
        self.effects.push(Effect::Closure { units: units.to_vec() });
        let cover = self.request.as_ref().map(CanonicalRequest::edep_cover).transpose()?.flatten();
        self.metadata.set_edep_cover(cover.as_ref(), &self.effects);
        let stamp = self.request.as_ref().map(CanonicalRequest::edep_stamp).transpose()?.flatten();
        self.metadata.set_edep_stamp(stamp, &self.effects);
        Ok(self)
    }

    pub fn with_owner_text_erase(mut self, evidence: rtdb_fold_persisted::sections::TextEraseCorrections) -> Result<Self> {
        let cut = Cut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        if evidence.cut() != cut || !evidence.has_sources()
            || self.appended.as_ref().is_some_and(|sections| !sections.routed || sections.text_erase.is_some())
        {
            return Err(invalid_record());
        }
        let sections = self.appended.get_or_insert_with(|| MetadataSections::routed(None, None, None));
        sections.text_erase = Some(evidence);
        Ok(self)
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
    pub fn row_removals(&self) -> rtdb_fold_persisted::row_deadlines::RowRemovals {
        let cut = Cut { basis: self.receipt.basis, system_time: self.receipt.system_time };
        db_writer::row_removals(cut, &self.metadata, &self.effects)
    }

    /// This transaction as a shard taking over cells from another stream applies it (SHARD-v1 V8, §9 step 2): each row
    /// effect whose row lies at a cell `owns` holds, its metadata and every placement class, which every shard applies,
    /// and the Store and erase-scope effects only where `owns` holds `Home`, where every Store and the erase ledger
    /// are. A row's cell is its iid's first eight bytes for a placed table and `RowCell::Home` otherwise, its class read from
    /// `head`, or from the transaction's own `Place` effect where it declares one. Its receipt row moves with its anchor's
    /// cell: applied only where `owns` holds [`ResolvedTransact::anchor`]'s first cell, so a home-anchored receipt stays with home's
    /// owner and a receipt anchored at a moved place moves with it. A transaction whose rows and receipt all lie in
    /// `owns` is unchanged. A kept contribution from erase or expiry follows the ended row's cell into that owner's
    /// partial of the place (SHARD-v2 R57 §3.1).
    pub fn retaining_places(&self, head: &HeadState, owns: &impl Owns) -> Result<Self> {
        if self.text_erase().is_some_and(|evidence| !evidence.has_sources()) {
            return Err(invalid_record());
        }
        let keys = head.snapshot().lineage_keys();
        let mut declared: BTreeMap<TableRef, rtdb_value::id::PlacementClass> = BTreeMap::new();
        let mut effects = Vec::with_capacity(self.effects.len());
        for effect in &self.effects {
            let class = |table: &TableRef| class_of(&declared, head, table);
            // An escrowed bound's block lies at the shard its key names, routed by no placement (SHARD-v2 R59).
            if let Some(shard) = crate::typed::bound_places::block_shard(effect) {
                if owns.shard_local(shard) {
                    effects.push(effect.clone());
                }
                continue;
            }
            let keep = match effect {
                Effect::Place { .. } => true,
                Effect::Put { table, cells, .. } => {
                    let id = cells.get("_id")
                        .ok_or_else(|| Anomaly::from_code(crate::errors::TRANSACTION_ROW, "A put has no _id"))?.owned_entity_id()?;
                    let class = class(table);
                    if let Some(namespace) = self.metadata.definition_namespace(table)
                        .or_else(|| head.meta.index().tenancy_namespace(table, head.cut().basis))
                    {
                        let EntityId::Binary(key) = &id else { return Err(invalid_record()); };
                        let (iid, _) = crate::typed::placer::sliced_address(keys, &class, namespace, table, key)?;
                        owns.cell(RowCell::At(iid.cell()))
                    } else {
                        owns.cell(row_cell(keys, table, &class, &id, Some(cells))?)
                    }
                }
                Effect::Delete { table, id, .. } | Effect::Erase { table, id } => {
                    owns.cell(row_cell(keys, table, &class(table), id, None)?)
                }
                // A version erase names the iid it keyed the row at, which a table placed by a column other than `_id`
                // cannot recompute from the id alone: its place is that iid's prefix (SHARD-v2 typed places).
                Effect::EraseIid { table, iid, .. } | Effect::DeletePlaced { table, iid, .. } | Effect::EraseVersions { table, iid, .. } => owns.cell(if class(table).is_home() {
                    RowCell::Home
                } else {
                    RowCell::At(iid.cell())
                }),
                Effect::CountGroup { .. } | Effect::FamilyErase { .. } => owns.cell(RowCell::Home),
                // A unit's anchor row lies at the owner of its anchor cell, its marker at the owner of the writing cell (SHARD-v2
                // §5.1 K2, K3): one `Xact` carries both, and each owner keeps its own.
                Effect::Anchor { unit, .. } => owns.cell(unit.cell()),
                Effect::Marker { cell, .. } => owns.cell(*cell),
                Effect::BindingPremise { carrier, .. } => owns.cell(*carrier),
                Effect::LineageAttach(attach) => owns.cell(attach.unit.anchor().cell()),
                // The coordinator puts a scoped erase's closure in each participant's share alone (SHARD-v2 §5.1 K6): whoever
                // re-applies that share, a receiver of the participant's tail included, folds it.
                Effect::Closure { .. } => true,
                Effect::FoldExpired { table, place, projection, events } => {
                    let home = class(&table.table_ref()).is_home();
                    let events: BTreeSet<_> = events.iter().filter(|event| {
                        let cell = if home { RowCell::Home } else { RowCell::At(rtdb_value::id::Iid(event.version.iid).cell()) };
                        owns.partial(cell)
                    }).cloned().collect();
                    if !events.is_empty() {
                        effects.push(Effect::FoldExpired { table: table.clone(), place: place.clone(), projection: *projection, events });
                    }
                    continue;
                }
                Effect::CensusIndex { table, rows } => {
                    if class(table).is_home() {
                        if owns.cell(RowCell::Home) {
                            effects.push(effect.clone());
                        }
                    } else {
                        let kept: Vec<_> = rows.iter().filter(|(iid, _)| owns.cell(RowCell::At(iid.cell()))).cloned().collect();
                        if !kept.is_empty() {
                            effects.push(Effect::CensusIndex { table: table.clone(), rows: kept });
                        }
                    }
                    continue;
                }
            };
            if keep {
                effects.push(match effect {
                    // The kept count an erase counts lies in the partial of the owner of the row's cell, which a shard that
                    // re-applies the erase without owning that partial (it took the cell by handoff, and the giver's partial
                    // moves only whole, by its carry) never counts again.
                    Effect::EraseVersions { table, id, iid, versions, ends_visible, kept_counts }
                        if !kept_counts.is_empty() && !owns.partial(if class(table).is_home() { RowCell::Home } else { RowCell::At(iid.cell()) }) =>
                    {
                        Effect::EraseVersions {
                            table: table.clone(), id: id.clone(), iid: *iid, versions: versions.clone(), ends_visible: *ends_visible,
                            kept_counts: Default::default(),
                        }
                    }
                    _ => effect.clone(),
                });
            }
            if let Effect::Place { table, placement } = effect {
                declared.insert(table.clone(), placement.clone());
            }
        }
        let placement = head.meta.shard_placement();
        let keep_text_place = |key: &rtdb_index::section::SectionKey, place: &[u8]| {
            let place = crate::typed::placer::place_in(keys, &class_of(&declared, head, &key.table), place);
            Ok(keep_text_evidence(placement, owns, place))
        };
        let keep_sql_text_place = |key: &rtdb_index::section::SectionKey, place: &[u8]| {
            let class = class_of(&declared, head, &key.table);
            let place = rtdb_fold_persisted::live::sql_place(keys, &class, place);
            Ok(keep_text_evidence(placement, owns, place))
        };
        // A shared place's evidence is split by the cell of each source row: this owner keeps its own rows' records.
        let row = |iid: [u8; 16]| owns.cell(RowCell::At(rtdb_value::id::Iid(iid).cell()));
        let text_writes = self.text_writes().map(|updates| {
            updates.retaining_places(keep_text_place, keep_sql_text_place, &row)
        }).transpose()?.flatten();
        let text_erase = self.text_erase().map(|erase| erase.retaining_places(|key, place| {
            if rtdb_typed::model::typed_table(&key.table.schema, &key.table.table) {
                keep_text_place(key, place)
            } else {
                keep_sql_text_place(key, place)
            }
        }, &row)).transpose()?.flatten();
        // The row addresses keep the events whose cell `owns` holds, each with the writer receipt signed at the decision over the whole
        // commit (SHARD-v2 R61): a share and an adopted copy hold the original positions, never receipts a partial staging re-derives.
        let row_addresses = self.row_addresses().and_then(|addresses| addresses.retaining(|row| owns.cell(row.cell)));
        // The text section retains only complete places. Other sections are rebuilt over the receiving stream's catalog.
        let appended = (text_writes.is_some() || text_erase.is_some() || row_addresses.is_some())
            .then(|| MetadataSections::routed(text_erase, text_writes, row_addresses));
        // The receipt row lies at its anchor's cell: the first cell of its anchor place (SHARD-v2 R57 §3).
        let receipt_elsewhere = self.receipt_elsewhere || !owns.cell(self.anchor().anchor_cell());
        let mut metadata = self.metadata.clone();
        metadata.set_edep_stamp(self.edep_stamp(), &effects);
        metadata.scope_edep_cover(&self.metadata, &effects);
        Ok(Self { metadata, effects, receipt_elsewhere, appended, ..self.clone() })
    }

    /// [`Self::retaining_places`], with each router lifecycle row (SHARD-v2 ix-routers) kept where `owns` holds the typed
    /// place its generation's scope names, `places` locating that name under the scope's table at a [`Place`], instead
    /// of at `Home`: a router generation follows its logical place across a split, a merge and a seat transfer. A held
    /// copy and every index entry of it, its unit postings included, follow its source row's cell together (SHARD-v2 R33,
    /// R57 §1, R75), and a kept-total carry its row's place. Every other effect is retained exactly as
    /// [`Self::retaining_places`] retains it.
    pub fn retaining_places_and_routers(
        &self, head: &HeadState, owns: &impl Owns, places: crate::typed::placer::TypedPlaces,
    ) -> Result<Self> {
        use crate::typed::{hold_places::HeldSources, router_places::router_place};
        // A router row lies at its generation's place (SHARD-v2 ix-routers), never the key's iid prefix; every owner of a cell of
        // the place keeps its own copy of it (R57 §3). A kept count follows its row's cell, in [`Self::retaining_places`]. A held
        // copy lies at its source row's cell (SHARD-v2 R33, R57 §6), and its index entries with it (R57 §1, R75): each is kept
        // where `owns` holds the cell of the copy's source row, so no owner holds a copy without its entries or an entry
        // without its copy.
        let logical = |effect: &Effect| router_place(effect);
        let held = HeldSources::of(&self.effects);
        let locator = crate::typed::placer::Locator::new(head, places);
        let mut retained = self.retaining_places(head, owns)?;
        retained.effects.retain(|effect| logical(effect).is_none() && held.source(effect).is_none());
        for effect in &self.effects {
            if let Some((table, place)) = logical(effect) && owns.copy(places(head, &table, &place)) {
                retained.effects.push(effect.clone());
            }
            if let Some((table, key)) = held.source(effect) && owns.cell(locator.cell(&table, &key)) {
                retained.effects.push(effect.clone());
            }
        }
        retained.metadata.set_edep_stamp(self.edep_stamp(), &retained.effects);
        retained.metadata.scope_edep_cover(&self.metadata, &retained.effects);
        Ok(retained)
    }

    /// One owner's share of a publication settled across the owners of a database of shards (SHARD-v2 R37, R57 §7): its
    /// metadata settles `edit`, that owner's own staging-root edit, or nothing where the owner holds no part of it.
    pub fn with_owner_staging(mut self, edit: Option<rtdb_fold_persisted::history::StagingRootEdit>) -> Self {
        self.metadata.set_staging(edit);
        self
    }

    /// The deciding owner alone retains the counter effects of the whole decision.
    pub fn retain_owner_counter_edit(mut self, owner: rtdb_format::log_record::shard::ShardId) -> Self {
        if self.metadata.owner_counter_edit().is_some_and(|edit| edit.tenure.owner != owner.0) {
            self.metadata.set_owner_counter_edit(None);
        }
        self
    }

    /// Installs the decided tenancy projection of this owner's share.
    pub fn with_owner_tenancy(mut self, edits: Option<rtdb_fold_persisted::history::TenancyEdits>) -> Self {
        self.metadata.set_tenancy_edits(edits);
        self
    }

    /// Marks whether this transaction's receipt row lies outside the applying shard:
    /// used when folding a cross-shard share whose effects its coordinator already split
    /// for the participant, so only the shard owning the anchor writes the receipt row.
    pub fn with_receipt_elsewhere(mut self, elsewhere: bool) -> Self {
        self.receipt_elsewhere = self.receipt_elsewhere || elsewhere;
        self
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

    /// This record applied by a shard that must not arm the deadlines of `foreign`, rows it does not own.
    pub fn with_foreign_deadlines(mut self, foreign: BTreeSet<rtdb_history::row_deadline::RowAddress>) -> Self {
        self.foreign_deadlines = foreign;
        self
    }

    /// The bound rows `own` deletes while folding a global definition (R59 and R87 §2.7.1).
    /// Home's record authenticates every delete. This local fold carries only the owned effects.
    pub fn bound_deletes_at(&self, head: &HeadState, own: rtdb_format::log_record::shard::ShardId) -> Option<Self> {
        if self.metadata.defines().is_empty() { return None; }
        let effects: Vec<Effect> = self.effects.iter()
            .filter(|effect| crate::typed::bound_places::definition_delete(head, effect) == Some(own))
            .cloned().collect();
        if effects.is_empty() { return None; }
        let mut receipt = self.receipt.clone();
        receipt.adapter = None;
        receipt.erasure = None;
        receipt.cancelled_deadlines.clear();
        Some(Self { receipt, metadata: Metadata::default(), effects, foreign_deadlines: BTreeSet::new(),
            appended: None, adapter_frame: None, request: None, ..self.clone() }.with_receipt_elsewhere(true))
    }

    /// Whether applying it writes no receipt row, its anchor place lying outside the shard that applies it.
    pub fn receipt_elsewhere(&self) -> bool { self.receipt_elsewhere }

    /// This record applied by shard `owner`, which settles only the kept events whose row's cell it owns (SHARD-v2 R44).
    pub fn with_kept_owner(mut self, owner: rtdb_format::log_record::shard::ShardId) -> Self {
        self.kept_owner = Some(owner);
        self
    }

    /// The shard whose partial the kept events this record carries settle into when it applies them: home where unset.
    pub(crate) fn kept_owner(&self) -> rtdb_format::log_record::shard::ShardId {
        self.kept_owner.unwrap_or(rtdb_format::log_record::shard::ShardId::HOME)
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
            | Effect::Anchor { .. } | Effect::Marker { .. } | Effect::Closure { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_) => None,
        }).collect()
    }

    /// Whether it changes anything other than individual rows: an erase, a placement class or its metadata.
    pub fn has_non_row_writes(&self) -> bool {
        !self.metadata.is_empty()
            || self.effects.iter().any(|effect| matches!(effect, Effect::Erase { .. } | Effect::EraseIid { .. } | Effect::EraseVersions { .. }
                | Effect::FamilyErase { .. } | Effect::Place { .. } | Effect::Anchor { .. } | Effect::Marker { .. }
                | Effect::Closure { .. } | Effect::BindingPremise { .. } | Effect::LineageAttach(_)))
    }

    pub fn erases(&self) -> bool { self.effects.iter().any(Effect::is_erase) }

    /// Whether it is a router generation's change or calibration (SHARD-v2 ix-routers): a router is per (table, place, owner),
    /// so every owner that folds it holds its own copy of its rows and of its receipt (R57 §3).
    pub fn is_router_change(&self) -> bool { self.receipt_namespace == Some(crate::typed::routers::router_namespace()) }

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

    pub fn with_xact_opening(mut self, opening: Option<rtdb_history::certificate::XactOpening>) -> Self {
        self.receipt.xact_opening = opening;
        self
    }

    /// Routing bindings for the selectors of the committed arm of an unplaced typed erase.
    /// The canonical request already records those selectors, so replay derives identical ledger metadata.
    pub(crate) fn erased_anchor_keys(&self) -> Result<BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>> {
        use rtdb_typed::submit::{Evidence, Mutation};
        let Some(Evidence::Applied { branch, erasures, .. }) = &self.receipt.adapter else {
            return Ok(BTreeSet::new());
        };
        if erasures.is_empty() { return Ok(BTreeSet::new()); }
        let request = self.request.as_ref().ok_or_else(invalid_record)?.decode()?;
        let (_, submit) = request.adapter_submit().ok_or_else(invalid_record)?;
        let ops = submit.selected_ops(*branch).ok_or_else(invalid_record)?;
        // Committed pre-R97 selectors may be short. Their digests still close on replay.
        Ok(ops.iter().filter_map(|op| match op {
            Mutation::Erase(erase) => Some(erase.units.iter()),
            _ => None,
        }).flatten().filter_map(|unit| rtdb_value::unit_digest::UnitAnchorKey::of(unit).ok()).collect())
    }

    pub fn receipt(&self) -> &Receipt { &self.receipt }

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

pub(crate) fn invalid_record() -> Anomaly {
    Anomaly::from_code(crate::errors::INVALID_RESOLVED_TRANSACTION, "The record cannot be applied at the committed position")
}

fn feature_required(feature: &str) -> Anomaly {
    Anomaly::from_code(crate::errors::FEATURE_REQUIRED, format!("Required feature {feature} is unavailable"))
}

#[cfg(test)]
mod tests;
