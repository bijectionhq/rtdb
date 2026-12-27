//! An in-memory log and section source for the typed data plane.

use rtdb_typed::summary_witness::SummaryWitness;
use std::borrow::Cow;
use std::{
    collections::{BTreeMap, BTreeSet},
    num::NonZeroU64,
    ops::Bound::{self, Excluded, Included},
    sync::{Arc, Mutex},
};

use rtdb_history::basis::{BasisSelector, History, OpenedBasis, RestoreLink, basis_ahead};
use rtdb_history::fork_scope::{ForkScopeFilter, admit_fork_filter};
use rtdb_history::row_deadline::{RowAddress, Slots};
use rtdb_crypto::row_iid::RowIidKey;
use rtdb_value::hash::Digest;
use rtdb_value::{
    coord::{Cut, DatabaseId, LogCut, LogId, TimedCut, Version},
    error::{Anomaly, IncorrectKind, Kind, Overload},
    scope::{DecisionScope, ScopeFilter, RowAccess, ScopeTagColumn},
    order_time::OrderTime,
    time::EventOp,
    timestamp::Timestamp,
    key_id::KeyId,
};
use sha2::{Digest as _, Sha256};

use rtdb_history::change_positions::HashRangeIndex;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed::{
    changes::{CHANGE_WINDOW, ChangeAction, ChangeCursor, ChangeGroup, ChangeLimits, ChangeReceipt, Changes, EraseNotice, ErasedEdit, ErasedRow, WhyEnded, feed_end, erase_notice, ExpiredFeed, FeedWindow, IntervalErase, IntervalErases, KeySelector, KeyedSelection, LastRestore, PastRestore, PriorImage, PutOrigin, ReceiptedChange, RemovalSeen, Replaced, RowChange, Selected, change_before_images, envelope, feed_window, page::{NativeBudget, change_bytes}, lanes::Lane, may_hold_erased, prior_images, range_completeness, retain_latest_rows, span, surviving_slices, names_series},
    index_projection::{Image, index_targets, maintained_keys, staged_projections},
    erase::ErasedUnits,
    filter::{NamedPlaces, Predicate, ValidSelect, WitnessSelection},
    interest::{IndexedSelection, PlaceFamilyRows, Selection, WitnessInterest},
    judge::{judge_step::{RetryRoute, retry_route}, woken::{self, first_woken}, BatchOutcome, PreparedBatch, Resolution, SubmitJudge},
    model::{Defined, Row, TableName, ValidTime, Value, retention_hold_definition},
    query::{Query, Shape},
    read::{self, AdapterOrigin, AnswerWitness, ReadResult},
    reservation::{self, AfterConflict},
    submit::{
        ChangeError, Evidence, ExpiryEntry, FamilyHoldVersion, Guard, Head, HeldDeadline, IndexedGuardBasis, IndexedGuardError,
        IndexedGuardSelection, Mutation, Predecessor, Recorded, Refusal, RetainedReceipt,
        Submit, TableChanges, UnitVersion, Write, SWEEP_PAGE_SIZE,
        wakeup_lane::{WakeupRegistry, require_read_scope},
    },
    recorded_answer::{AnswerErasure, AnswerObservation, RecordedAnswer},
    total_basis::TotalBasis,
};

use rtdb_index::{derive::{Asserted, ProjectableImage, derive_event}, guard_token::GuardToken, kept_total::{KeptGroup, KeptTotalIdentity}, projection::VersionId, read_token::{AnswerHandle, AnswerReadToken, AnswerRecipeToken, DerivedReadToken, TokenPayload, TokenSealer}, section::{HeadSection, IndexDelta, Section, SectionKey}};
use rtdb_index_witness::{footprint::{Effect, Use}, touch::{Asked, touches}, witness::{DerivedMatcher, KeptCount, ReadPlaces, SummaryClock, WitnessEvidence}};

#[macro_use]
mod snapshot;
pub use snapshot::MaterializedSnapshot;
pub(crate) use snapshot::FullSnapshotSize;

mod ancestry;
pub mod family;
pub mod feeds;
pub mod local_receipt;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod family_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod clock_step;
mod controls;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod control_step;
mod deadlines;
pub mod pending;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod deadlines_step;
mod decided;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod decided_step;
mod ended_rows;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod engine_step;
mod epochs;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod erase_turn;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_w29_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod memory_w33_step;
mod place_census;
mod purge;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod purge_step;
mod reads;

/// A retained local coordinate authenticated by the issuing memory engine.
/// Detached snapshots can issue this, never a durable or keeper receipt.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct AdmittedRead(TimedCut);

impl AdmittedRead {
    pub fn cut(self) -> TimedCut { self.0 }
}
pub mod relations;
mod transitions;
mod points;
mod retention;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod retention_step;
mod stats;
mod submissions;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod submissions_step;
mod source;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod source_step;

pub use decided::DecidedSubmit;
pub use controls::RegisterBasis;
pub use retention::{CollectionPace, CursorPin, EvidenceRetention, IndexedSealedChanges, LocalClock, RetentionPolicy};
pub use retention_step::StampRefusal;
pub(crate) use retention_step::{ExpiryPlan, expiry_plan};

use engine_step::{CountAction, Covered, PriorSight, TakenImage};
use memory_w29_step::GapTouch;
use rtdb_history::certificate::CutEvidence;

type Result<T, E = Anomaly> = std::result::Result<T, E>;

/// Infrequently edited registers shared with a frozen checkpoint.
#[derive(Clone, Default)]
struct Shared<T>(Arc<T>);

impl<T> std::ops::Deref for Shared<T> {
    type Target = T;
    fn deref(&self) -> &T { &self.0 }
}

impl<T: Clone> std::ops::DerefMut for Shared<T> {
    fn deref_mut(&mut self) -> &mut T { Arc::make_mut(&mut self.0) }
}

type CarryEvent = (SectionKey, Vec<u8>, [u8; 32]);

/// A snapshot choice depends on both the selected state and the family
/// mask in force when the statistics were inspected.
#[derive(Debug)]
pub struct MemoryJoinOrder {
    pub choice: rtdb_typed::planning::PlanChoice<Vec<usize>>,
    pub custody_edep: Option<u64>,
}

/// Page materialization and observation policy for an embedded read.
#[derive(Clone, Copy, Debug, Default)]
pub struct ReadOptions {
    pub max_page_bytes: Option<u64>,
    pub witness: AnswerWitness,
}

/// A finished read and its authenticated witnesses, in query order.
pub struct MemoryRead {
    pub cut: TimedCut,
    /// The time at which the caller judges expiry over this answer ([`MemoryDatabase::order_time`]), where `cut` holds the
    /// time of the data.
    pub order_time: Option<OrderTime>,
    pub result: ReadResult,
    pub witnesses: Vec<Option<Vec<u8>>>,
    pub recorded_answers: Vec<Option<AnswerObservation>>,
    pub fuse_records: BTreeMap<usize, Vec<Option<AnswerObservation>>>,
    /// Erasure-family dependency of this retained cut and its applied masks.
    pub custody_edep: Option<u64>,
    /// The read's cut evidence, which a client judges with the one verifier (`rtdb_history::certificate::judge`, R79 §3.3):
    /// always [`CutEvidence::Embedded`]. Use [`MemoryDatabase::admit_read`] to check local issuance.
    pub evidence: CutEvidence,
    cut_token: Vec<u8>,
}

impl MemoryRead {
    /// Borrow an aligned projection while this read retains the cut and witnesses.
    ///
    /// ```compile_fail,E0505
    /// use rtdb_typed_memory::memory::MemoryRead;
    /// use rtdb_value::aligned::AlignedFrameBuilder;
    /// fn release_early(read: MemoryRead, builder: &mut AlignedFrameBuilder) {
    ///     let row = read.aligned_page(0, "payload", builder).unwrap().frame().row(0).unwrap();
    ///     drop(read);
    ///     assert!(!row.value.is_empty());
    /// }
    /// ```
    pub fn aligned_page<'a>(
        &'a self, query: usize, column: &'a str, builder: &'a mut rtdb_value::aligned::AlignedFrameBuilder,
    ) -> Result<rtdb_typed::read::AlignedBinaryPage<'a>, rtdb_value::aligned::FrameError> {
        rtdb_typed::read::aligned_binary_page(&self.result.answers, query, column, builder)
    }
}

pub struct RegisteredWitness(WitnessInterest);

/// One decision for a feed cursor. A restore always carries its surviving
/// cap and an expired cursor carries only the evidence allowed to its reader.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FeedSpan<T> {
    Covered(T),
    Restored(LastRestore),
    Expired(ExpiredFeed),
}

impl<T> FeedSpan<T> {
    fn map<U>(self, project: impl FnOnce(T) -> U) -> FeedSpan<U> {
        match self {
            Self::Covered(value) => FeedSpan::Covered(project(value)),
            Self::Restored(marker) => FeedSpan::Restored(marker),
            Self::Expired(ended) => FeedSpan::Expired(ended),
        }
    }
}

/// Catalog at the end of one uninterrupted native feed interval.
pub struct FeedCatalog<'a> {
    through: TimedCut,
    state: &'a State,
}

impl FeedCatalog<'_> {
    pub fn through(&self) -> TimedCut { self.through }

    /// The catalog retains dropped names until their next definition.
    /// This covers the table that ended inside the page, even if its
    /// definition predates retention. The commit judge's private bounds
    /// ledgers have no public row feed. Charge before copying each name.
    pub fn tables(
        &self, work: &mut rtdb_typed::changes::assembly::Work,
    ) -> Result<BTreeSet<TableName>, rtdb_typed::changes::assembly::Refused> {
        let mut tables = BTreeSet::new();
        for table in self.state.tables.keys().chain(self.state.dropped.keys()) {
            if rtdb_typed::bound::is_bound_table(table) { continue; }
            work.charge(std::mem::size_of::<TableName>().saturating_add(table.schema.len()).saturating_add(table.name.len()), 1)?;
            tables.insert(table.clone());
        }
        Ok(tables)
    }
}

/// A live witness judged at one observation time: the version at which it was first invalidated, or the first instant at
/// which time alone can invalidate it with no commit (`recheck_at`), the embedded twin of the hosted
/// `rtdb_tx::transact::LiveWitness`. A live feed with no commit wakes at the earliest `recheck_at` of its interests.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum WitnessVerdict {
    Invalidated(Version),
    Stable { recheck_at: Option<Timestamp> },
}

impl WitnessVerdict {
    pub fn invalidated(self) -> Option<Version> {
        match self {
            Self::Invalidated(at) => Some(at),
            Self::Stable { .. } => None,
        }
    }
}

/// A positioned interest drains its row page through the first invalidating observation before ending.
pub enum WitnessChanges {
    Page(Changes),
    Invalidated(Version),
}

/// One attempt seen by the embedded ordering port.
#[derive(Debug)]
pub enum SubmitOrder {
    Settled(Evidence),
    RecordedRefusal { head: Head, cause: Refusal },
    Conflict { refusal: Refusal, previous: AfterConflict },
    Refused(Refusal),
    ReservationRefused(reservation::Refusal),
    Deferred { until: Timestamp },
}

impl SubmitOrder {
    /// Project only after journaling. Retained evidence always stays in its
    /// physical order, so a replay can project through its own input slots.
    pub fn submitted(mut self, ordinals: &rtdb_typed::submit::SubmissionOrdinals) -> Option<Self> {
        let mapped = match &mut self {
            Self::Settled(evidence) => ordinals.evidence(evidence),
            Self::RecordedRefusal { cause, .. } | Self::Refused(cause) | Self::Conflict { refusal: cause, .. } =>
                ordinals.refusal(cause),
            Self::ReservationRefused(_) | Self::Deferred { .. } => Some(()),
        };
        mapped.map(|()| self)
    }
}

enum OrderedDecision {
    /// It took a position, and its record is installed.
    Decided(Box<DecidedSubmit>),
    /// It took none.
    Settled(Evidence),
    Deferred { until: Timestamp },
}

/// What a child takes from its parent. Only a child that takes the whole database can continue it.
#[derive(Clone, Copy, Debug)]
pub enum ForkShare<'a> {
    /// The child continues the database: every row and every deadline and wakeup live at the cut.
    Continue,
    /// The child branches from the database: the rows the filter selects, or all, and no deadline or wakeup.
    Branch(Option<&'a ForkScopeFilter>),
}

/// A historical fork reads the selected cut but starts its own log above
/// the parent's *root*. The intervening versions are never child frames.
/// The marker reported to observers need not be the latest inherited one.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct BirthLine {
    cut: u64,
    root: u64,
    reported: Option<Version>,
}

impl BirthLine {
    fn first(self) -> Option<u64> {
        rtdb_history::basis::line_start(1, Some(self.root))
    }

    fn excludes(self, version: u64) -> bool {
        memory_w29_step::between_lines(self.cut, self.root, version)
    }

    fn positions(self, floor: u64, head: u64) -> impl Iterator<Item = u64> {
        let inherited = memory_w29_step::inherited_position(self.cut, floor, head);
        inherited.into_iter().chain(self.first().into_iter().flat_map(move |first| first.max(floor)..=head))
    }

    fn stored(self) -> (u64, u64, Option<Version>) { (self.cut, self.root, self.reported) }
}

/// A snapshot of one embedded database's passive plane.
///
/// The caller supplies database identity, time and private token key material.
/// A fork shares the family's monotone erase ledger and takes a copy-on-write snapshot at its birth cut.
pub struct MemoryDatabase {
    pub(crate) publication: family::Publication,
    id: [u8; 16],
    key: [u8; 32],
    row_iids: Arc<RowIidKey>,
    head: u64,
    birth: BirthLine,
    retention: retention::Retention,
    binding_proposal_window: Option<(std::time::Duration, std::time::Duration)>,
    state: Arc<State>,
    history: imbl::OrdMap<u64, Arc<Entry>>,
    keyed_history: KeyedHistory,
    named_global_history: Shared<BTreeMap<Vec<u8>, BTreeSet<Version>>>,
    /// By [`receipt_key`](rtdb_typed::submit::receipt_key), as the hosted slots are. It tells whether a key is used and until
    /// when, and holds neither the principal nor the key a caller sent, so a redacted receipt keeps no more than their digest.
    receipts: imbl::OrdMap<rtdb_value::retry_identity::RetryIdentity, MemoryReceipt>,
    reservations: Shared<reservation::Book>,
    reservation_limits: Option<reservation::Limits>,
    restores: Shared<Vec<RestoreLink>>,
    /// Unfiltered births carry the complete visible restore chain.
    /// A filtered birth starts a new history without inherited intervals.
    inherited_restores: Option<Shared<Vec<RestoreLink>>>,
    erasures: Arc<Mutex<purge::Family>>,
    masked_armings: Shared<BTreeSet<uuid::Uuid>>,
    answers: Mutex<HeldAnswers>,
    member: Option<Arc<purge::MemberHistory>>,
    #[cfg(any(test, feature = "test-support"))]
    fault_hook: Option<Arc<dyn Fn(&str) -> Result<()> + Send + Sync>>,
}

/// A retained receipt with the erasure units it depends on: the units of every row its decision wrote or read, as the
/// persisted host attaches them to its `rtdb$receipts` row (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
#[derive(Clone)]
enum MemoryReceipt {
    Comparable {
        commitment: Digest,
        fingerprint: Digest,
        recorded: Recorded,
        units: BTreeSet<KeyId>,
        /// A later erase reaching a folded table covers rows we cannot enumerate.
        folded: Folded,
        since: usize,
    },
    Redacted { position: Version },
}

/// The tables whose rows a decision read as a fold: a bound's ledger rows or a count of occupied places.
#[derive(Clone, Debug, Default, PartialEq)]
struct Folded {
    tables: BTreeSet<[u8; 16]>,
    /// Whether it read a fold whose rows' table its carrier does not name.
    any: bool,
}

impl Folded {
    fn note_ledger(&mut self, row: &Row) {
        match rtdb_typed::bound::ledger_table_prefix(row) {
            Some(prefix) => { self.tables.insert(prefix); }
            None => self.any = true,
        }
    }

    fn reached_by(&self, erased: &BTreeSet<TableName>) -> bool {
        self.any || erased.iter().any(|table| self.tables.contains(&rtdb_typed::bound::table_prefix(table)))
    }
}

impl MemoryReceipt {
    fn position(&self) -> Version {
        match self {
            Self::Comparable { recorded: Recorded::Applied { head, .. } | Recorded::Refused { head, .. }, .. } => head.cut.through,
            Self::Redacted { position } => *position,
        }
    }

    fn read(&self, closed: &BTreeSet<KeyId>, reached_since: impl FnOnce(&Folded, usize) -> bool) -> RetainedReceipt<&Recorded> {
        if let Self::Comparable { fingerprint, recorded, units, folded, since, .. } = self
            && memory_step::receipt_stays_comparable(true, units.is_disjoint(closed), reached_since(folded, *since))
        {
            return RetainedReceipt::Comparable { fingerprint: *fingerprint, recorded };
        }
        RetainedReceipt::Redacted { position: self.position() }
    }
}

// A checkpoint can outlive a map update. Share immutable observation bytes and erasure sets across roots.
type HeldAnswers = Shared<BTreeMap<AnswerHandle, Arc<HeldAnswer>>>;

struct HeldAnswer {
    body: Vec<u8>,
    erasure: AnswerErasure,
}

/// The declarations that a table name keeps when its table is dropped.
#[derive(Clone, Debug)]
struct Dropped {
    /// A later definition has it again.
    visibility: Option<ScopeTagColumn>,
    /// Whether the keys of the table determined its placement. A later definition repeats it.
    placed: bool,
    /// Whether a restore kept the rows of the table. A later definition repeats it.
    rewind_exempt: bool,
    /// The commit that dropped the table.
    at: Version,
}

#[derive(Clone, Default)]
struct State {
    /// The log this cut descends from.
    ancestry: ancestry::Ancestry,
    instant_series: imbl::OrdMap<(TableName, Vec<u8>, Vec<u8>), Arc<rtdb_typed::read::series::IndexedTimeline>>,
    custody_edep: Option<u64>,
    generation_floors: rtdb_typed::generation_floor::GenerationFloors,
    named_globals: imbl::OrdMap<Vec<u8>, Version>,
    time: Option<Timestamp>,
    incarnation: u64,
    tables: imbl::OrdMap<TableName, Arc<Table>>,
    /// What each dropped table leaves to a later definition of its name, as in the hosted catalog.
    dropped: imbl::OrdMap<TableName, Dropped>,
    definitions: Arc<BTreeMap<TableName, Defined>>,
    sections: imbl::OrdMap<rtdb_index::section::SectionKey, HeadSection>,
    deadlines: deadlines::DeadlineSlots,
    wakeups: Arc<WakeupRegistry>,
    wakeup_lane_origin: rtdb_typed::changes::lanes::LaneOrigin,
    wakeup_progress: imbl::OrdMap<rtdb_typed::submit::wakeup_lane::WakeupLaneAddress, rtdb_typed::changes::lanes::LaneProgress<ChangeCursor>>,
    expiries: imbl::OrdSet<(i64, TableName, Vec<u8>)>,
    expiries_by_table: imbl::OrdMap<TableName, imbl::OrdSet<(i64, Vec<u8>)>>,
    carries: Arc<CarryBook>,
    /// The structural epochs in force at this cut ([`epochs`]).
    epochs: Arc<rtdb_value::epochs::StructuralEpochs>,
}

impl State {
    fn insert_table(&mut self, name: TableName, table: Table) {
        Arc::make_mut(&mut self.definitions).insert(name.clone(), table.def.clone());
        self.tables.insert(name, Arc::new(table));
    }

    fn global_generation(&self, record: &rtdb_typed::submit::GlobalRef) -> Option<Version> {
        use rtdb_typed::submit::GlobalRef;
        match record {
            GlobalRef::Definition(table) => self.tables.get(table).map(|table| table.defined_at),
            GlobalRef::Named(key) => self.named_globals.get(key).copied(),
        }
    }
}

/// Payload-free residues and their matching settlement history at one snapshot.
#[derive(Clone, Default)]
struct CarryBook {
    kept_counts: BTreeMap<(SectionKey, Vec<u8>, Timestamp), u64>,
    grouped: BTreeMap<(SectionKey, Vec<u8>, Timestamp), rtdb_index::section::WideSummary>,
    settled: BTreeMap<CarryEvent, Timestamp>,
    reflected_erases: usize,
}

/// Retained cuts share both the vector's branches and individual payloads.
#[derive(Clone, Default)]
struct EventList {
    slots: EventSlots,
    purged: bool,
}

#[derive(Clone, Default)]
enum EventSlots {
    #[default]
    Empty,
    Single(Arc<Event>),
    Many(Arc<imbl::Vector<HistorySlot>>),
}

type HistoryVectorIter<'a> = <&'a imbl::Vector<HistorySlot> as IntoIterator>::IntoIter;

enum EventIter<'a> {
    Single(Option<&'a Event>),
    Many(HistoryVectorIter<'a>),
}

impl<'a> Iterator for EventIter<'a> {
    type Item = &'a Event;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(slot) => slot.take(),
            Self::Many(iter) => iter.next().map(|slot| slot.event.as_ref()),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Single(slot) => {
                let len = usize::from(slot.is_some());
                (len, Some(len))
            }
            Self::Many(iter) => iter.size_hint(),
        }
    }
}

impl DoubleEndedIterator for EventIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        match self {
            Self::Single(slot) => slot.take(),
            Self::Many(iter) => iter.next_back().map(|slot| slot.event.as_ref()),
        }
    }
}

impl ExactSizeIterator for EventIter<'_> {
    #[inline]
    fn len(&self) -> usize {
        match self {
            Self::Single(slot) => usize::from(slot.is_some()),
            Self::Many(iter) => iter.len(),
        }
    }
}

#[derive(Clone)]
struct HistorySlot {
    event: Arc<Event>,
    /// The envelope of the block that ends at this slot.
    envelope: (i64, i64),
}

impl EventList {
    /// The valid time of a version, and the envelope of the block that ends at it.
    fn block(&self, at: usize) -> ((i64, i64), (i64, i64)) {
        match &self.slots {
            EventSlots::Many(slots) => (span(slots[at].event.valid), slots[at].envelope),
            _ => (span(self[at].valid), span(self[at].valid)),
        }
    }

    #[inline]
    fn len(&self) -> usize {
        match &self.slots {
            EventSlots::Empty => 0,
            EventSlots::Single(_) => 1,
            EventSlots::Many(slots) => slots.len(),
        }
    }

    #[inline]
    fn iter(&self) -> EventIter<'_> {
        match &self.slots {
            EventSlots::Empty => EventIter::Single(None),
            EventSlots::Single(event) => EventIter::Single(Some(event.as_ref())),
            EventSlots::Many(slots) => EventIter::Many(slots.iter()),
        }
    }

    #[inline]
    fn last(&self) -> Option<&Event> {
        match &self.slots {
            EventSlots::Empty => None,
            EventSlots::Single(event) => Some(event.as_ref()),
            EventSlots::Many(slots) => slots.last().map(|slot| slot.event.as_ref()),
        }
    }

    fn push(&mut self, event: Event) {
        let envelope = envelope::appended(self.len(), |at| self.block(at), span(event.valid));
        let slot = HistorySlot { event: Arc::new(event), envelope };
        match &mut self.slots {
            EventSlots::Empty => self.slots = EventSlots::Single(slot.event),
            EventSlots::Single(first) => {
                let older = HistorySlot { envelope: span(first.valid), event: Arc::clone(first) };
                self.slots = EventSlots::Many(Arc::new([older, slot].into_iter().collect()));
            }
            EventSlots::Many(slots) => Arc::make_mut(slots).push_back(slot),
        }
    }

    /// Of the `than` newest versions, those that hold an instant of `[from, to)`.
    fn newest_first(&self, than: usize, from: i64, to: i64) -> impl Iterator<Item = (usize, ValidTime)> + '_ {
        let len = self.len();
        let mut below = len;
        std::iter::from_fn(move || {
            below = envelope::newest_meeting(|at| self.block(at), len.saturating_sub(than), below, from, to)?;
            Some((len - below - 1, self[below].valid))
        })
    }

    fn window(&self, from: i64, to: i64) -> impl Iterator<Item = &Event> {
        rtdb_typed::changes::window_closure(self, from, to).into_iter()
            .map(|position| &self[self.len() - 1 - position])
    }

    fn at(&self, time: i64) -> Option<&Event> {
        if let Some(last) = self.last() && last.valid.contains(time) {
            return Some(last);
        }
        if time == i64::MAX { return self.iter().rev().find(|event| event.valid.contains(time)); }
        let (position, _) = self.newest_first(usize::MAX, time, time + 1).next()?;
        Some(&self[self.len() - 1 - position])
    }

    /// Mask a put and clear a delete's units without copying the discarded payload.
    fn purge(&mut self, index: usize) {
        let operation = match memory_step::decide_purge_slot(self[index].operation.kind()) {
            memory_step::PurgeSlotAction::ToErased => EventOperation::Erased,
            memory_step::PurgeSlotAction::ClearDeleteUnits => EventOperation::Delete(BTreeSet::new()),
            memory_step::PurgeSlotAction::NoOp => return,
        };
        self.purged |= matches!(operation, EventOperation::Erased);
        let event = self.slot_mut(index);
        *event = Arc::new(Event { operation, ..**event });
    }

    fn slot_mut(&mut self, index: usize) -> &mut Arc<Event> {
        match &mut self.slots {
            EventSlots::Single(event) if index == 0 => event,
            EventSlots::Many(slots) => &mut Arc::make_mut(slots)[index].event,
            _ => panic!("event index out of bounds: {index}"),
        }
    }

    #[cfg(test)]
    fn ptr_eq(&self, other: &Self) -> bool {
        match (&self.slots, &other.slots) {
            (EventSlots::Empty, EventSlots::Empty) => true,
            (EventSlots::Single(left), EventSlots::Single(right)) => Arc::ptr_eq(left, right),
            (EventSlots::Many(left), EventSlots::Many(right)) => Arc::ptr_eq(left, right),
            _ => false,
        }
    }

    #[cfg(test)]
    fn truncate(&mut self, len: usize) {
        match &mut self.slots {
            EventSlots::Empty => {}
            EventSlots::Single(_) if len == 0 => self.slots = EventSlots::Empty,
            EventSlots::Single(_) => {}
            EventSlots::Many(slots) => {
                let vec = Arc::make_mut(slots);
                vec.truncate(len);
                if vec.is_empty() {
                    self.slots = EventSlots::Empty;
                } else if vec.len() == 1 {
                    self.slots = EventSlots::Single(Arc::clone(&vec[0].event));
                }
            }
        }
    }
}

impl<'a> IntoIterator for &'a EventList {
    type Item = &'a Event;
    type IntoIter = EventIter<'a>;

    fn into_iter(self) -> Self::IntoIter { self.iter() }
}

impl std::ops::Index<usize> for EventList {
    type Output = Event;

    fn index(&self, index: usize) -> &Event {
        match &self.slots {
            EventSlots::Single(event) if index == 0 => event.as_ref(),
            EventSlots::Many(slots) => slots[index].event.as_ref(),
            _ => panic!("event index out of bounds: {index}"),
        }
    }
}

/// Persistent ordered row map with `BTreeMap`-compatible `range<T, R>` type parameter order.
#[derive(Clone, Default)]
struct RowMap(imbl::OrdMap<Vec<u8>, EventList>, Option<Box<points::Points>>);

impl RowMap {
    fn range<T: ?Sized, R>(&self, range: R) -> imbl::ordmap::RangedIter<'_, Vec<u8>, EventList, imbl::shared_ptr::DefaultSharedPtr>
    where
        R: std::ops::RangeBounds<Vec<u8>>,
    {
        self.0.range::<R, Vec<u8>>(range)
    }
}

impl std::ops::Deref for RowMap {
    type Target = imbl::OrdMap<Vec<u8>, EventList>;

    fn deref(&self) -> &Self::Target { &self.0 }
}

const POINTS_INDEX_THRESHOLD: usize = 256;

impl RowMap {
    fn get_key_value(&self, key: &[u8]) -> Option<(&Vec<u8>, &EventList)> {
        match &self.1 {
            None => self.0.get_key_value(key),
            Some(points) => points.get(key),
        }
    }

    fn get(&self, key: &[u8]) -> Option<&EventList> {
        self.get_key_value(key).map(|(_, events)| events)
    }

    fn insert(&mut self, key: Vec<u8>, events: EventList) {
        if let Some(points) = &mut self.1 {
            self.0.insert(key.clone(), events.clone());
            points.insert(key, events, self.0.len());
        } else {
            self.0.insert(key, events);
            if memory_step::should_build_points_index(false, self.0.len(), POINTS_INDEX_THRESHOLD) {
                let len = self.0.len();
                let mut points = Box::new(points::Points::default());
                for (existing_key, existing_events) in self.0.iter() {
                    points.insert(existing_key.clone(), existing_events.clone(), len);
                }
                self.1 = Some(points);
            }
        }
    }

    fn remove(&mut self, key: &[u8]) -> Option<EventList> {
        if let Some(points) = &mut self.1 { points.remove(key); }
        self.0.remove(key)
    }

    fn purge(&mut self, key: &[u8], index: usize) {
        if let Some(mut events) = self.get(key).cloned() {
            events.purge(index);
            self.insert(key.to_vec(), events);
        }
    }
}

impl<'a> IntoIterator for &'a RowMap {
    type Item = (&'a Vec<u8>, &'a EventList);
    type IntoIter = imbl::ordmap::Iter<'a, Vec<u8>, EventList, imbl::shared_ptr::DefaultSharedPtr>;

    fn into_iter(self) -> Self::IntoIter { self.0.iter() }
}

#[derive(Clone)]
struct Table {
    def: Defined,
    defined_at: Version,
    visibility: Option<ScopeTagColumn>,
    generation: u64,
    rows: RowMap,
    // Candidate rows by unit digest, in the same key order as the durable member index.
    unit_keys: imbl::OrdSet<Vec<u8>>,
    // The places of the rows. Fork filtering and snapshot restore rebuild this directory.
    place_directory: imbl::OrdMap<Vec<u8>, Vec<u8>>,
    // Row key of every recorded event version so witness admission and purge stay O(log rows).
    version_keys: imbl::OrdMap<VersionId, (Vec<u8>, usize)>,
    // Incremental cut-consistent statistics for public atemporal tables (empty on protected/temporal tables).
    stats: stats::TableStats,
}

impl Table {
    fn new(def: Defined, defined_at: Version, visibility: Option<ScopeTagColumn>, generation: u64) -> Self {
        Self {
            def,
            defined_at,
            visibility,
            generation,
            rows: RowMap::default(),
            unit_keys: imbl::OrdSet::new(),
            place_directory: imbl::OrdMap::new(),
            version_keys: imbl::OrdMap::new(),
            stats: stats::TableStats::default(),
        }
    }

    fn holds_rows(&self, erased: &BTreeSet<KeyId>) -> bool {
        self.rows.values().any(|events| events.iter().any(|event| event.row().is_some() && !event.erased(erased)))
    }

    fn places(&self) -> impl Iterator<Item = &[u8]> {
        self.place_directory.values().map(Vec::as_slice)
    }

    /// Purges one version of the row at `key`, and the entries that found the row by its units and its span.
    fn purge(&mut self, key: &[u8], index: usize) {
        let Some(events) = self.rows.get(key) else { return };
        let posted: BTreeSet<_> = events[index].posted().collect();
        self.rows.purge(key, index);
        let Some(events) = self.rows.get(key) else { return };
        for digest in posted {
            if !events.iter().any(|event| event.posted().any(|held| held == digest)) {
                self.unit_keys.remove(&rtdb_typed::seek::posted_key(&digest, key));
            }
        }
    }

    /// Whether a reader with `access` to the table reads `row`.
    fn admits(&self, access: RowAccess<'_>, row: &Row) -> bool {
        access.admits(self.visibility.as_ref().and_then(|label| row.scope_label(&label.column)))
    }

    fn event_by_version(&self, version: &VersionId) -> Option<&Event> {
        let (key, index) = self.version_keys.get(version)?;
        Some(&self.rows.get(key)?[*index])
    }
}

#[derive(Clone)]
struct Entry {
    state: Arc<State>,
    delta: IndexDelta,
    expiry_transfers: BTreeSet<(SectionKey, VersionId)>,
    changes: BTreeMap<TableName, TableChanges>,
    erased: ErasedAddresses,
    feed: Arc<Vec<StoredChange>>,
}

/// One witness and what its judge holds fixed while it goes over the commits behind it.
struct WitnessCase<'a> {
    witness: &'a WitnessEvidence<WitnessSelection, SummaryWitness>,
    predicate: &'a Predicate,
    /// The registry behind each section of a membership.
    registries: BTreeMap<&'a SectionKey, TableName>,
    scope: &'a ScopeFilter,
    valid: ValidSelect,
    since: u64,
    /// The time of a total that no clock follows.
    captured_liveness: Option<Timestamp>,
}

impl<'a> WitnessCase<'a> {
    fn judged_case(
        witness: &'a WitnessEvidence<WitnessSelection, SummaryWitness>, predicate: &'a Predicate, scope: &'a ScopeFilter,
        aggregate_page: bool, clocked: bool,
    ) -> Self {
        let registries = witness.footprint().memberships().filter_map(|index| {
            let table = TableName::new(&index.section.table.schema, &index.section.table.table)?;
            Some((&index.section, table))
        }).collect();
        let time = witness.footprint().total_time();
        let all = memory_w33_step::judges_all_valid(aggregate_page, time.map(|time| time.frame.moving_valid_time));
        Self {
            witness, predicate, registries, scope,
            valid: if all { ValidSelect::All } else { witness.selection().valid },
            since: witness.cut().basis.position(),
            captured_liveness: time.filter(|_| !clocked).map(|time| time.frame.live_at),
        }
    }

    /// Whether the commit at `at` ends the answer whatever its index entries say.
    fn rereads(&self, at: u64, entry: &Entry) -> bool {
        self.wakes_reader(at, entry) || entry.erased.reach(self.witness, &entry.state, self.scope) || self.was_replaced(entry)
    }

    /// Whether the commit changed a row that the answer asked for and that the reader may see.
    fn wakes_reader(&self, at: u64, entry: &Entry) -> bool {
        let selection = self.witness.selection();
        let label = entry.state.tables.get(&selection.table).and_then(|table| table.visibility.as_ref());
        let access = self.scope.for_table(label.is_some());
        let footprint = self.witness.footprint();
        // The entries of an index are judged at `valid`, so a new place is too.
        let taken = if footprint.is_place_selection() { self.predicate.valid } else { self.valid };
        let images: Vec<_> = entry.changes.get(&selection.table).into_iter().flat_map(|change| &change.images).map(|(_, row)| {
            let asked = Asked {
                selected: self.predicate.admits_place(&row.place) && taken.admits(&row.valid),
                timed: self.predicate.valid.admits(&row.valid), grows: self.predicate.grows(),
            };
            // A row that the reader may not see ends no answer: the end would tell of that row.
            let read = access.admits(label.and_then(|label| row.scope_label(&label.column)));
            woken::Image { at, asked: touches(&footprint.parts_at(&row.place), asked), read }
        }).collect();
        first_woken(&images, self.since).is_some()
    }

    /// Whether the commit replaced the selected table or a registry of it as a whole.
    fn was_replaced(&self, entry: &Entry) -> bool {
        self.registries.values().chain(std::iter::once(&self.witness.selection().table))
            .any(|table| entry.changes.get(table).is_some_and(|change| change.wholesale.is_some()))
    }

    /// Whether an index entry of the commit counts for the answer: its row is in the state behind the commit, is judged at the
    /// times of the witness, and the reader may see it.
    fn admits_signed(&self, entry: &Entry, section: &SectionKey, signed: &rtdb_index::section::SignedEntry) -> bool {
        let (table, valid, live_at) = if let Some(registry) = self.registries.get(section) {
            (entry.state.tables.get(registry), ValidSelect::All, None)
        } else {
            let live_at = self.witness.footprint().live_at(section).or(self.captured_liveness);
            (entry.state.tables.get(&self.witness.selection().table), self.valid, live_at)
        };
        let label = table.and_then(|table| table.visibility.as_ref());
        let access = self.scope.for_table(label.is_some());
        table
            .and_then(|table| table.event_by_version(&signed.version))
            .and_then(Event::row)
            .is_some_and(|row| valid.admits(&row.valid) && live_at.is_none_or(|time| row.live_at(time.0))
                && access.admits(label.and_then(|label| row.scope_label(&label.column))))
    }
}

impl Entry {
    /// The index entries of the commit without the retractions that a kept count of the same total took over.
    fn unfolded_writes(&self) -> Cow<'_, IndexDelta> {
        let mut writes = Cow::Borrowed(&self.delta);
        if self.expiry_transfers.is_empty() { return writes; }
        for (section, entries) in writes.to_mut() {
            // A fold retains the same contributor in this total. Its row removal still affects other indexes.
            entries.retain(|write| memory_w33_step::keeps_write((write.sign == rtdb_index::section::Sign::Minus)
                .then(|| self.expiry_transfers.contains(&(section.clone(), write.version)))));
        }
        writes
    }

    // sort_feed places every change of the same row together, including invisible ones.
    fn sole_edit(&self, ordinal: NonZeroU64, row: &RowChange) -> bool {
        let index = ordinal.get() as usize - 1;
        let same = |other: &StoredChange| {
            let other = &other.change;
            other.table == row.table && other.place == row.place && other.id == row.id
        };
        let matches_prev = index > 0 && same(&self.feed[index - 1]);
        let matches_next = self.feed.get(index + 1).is_some_and(same);
        memory_step::is_sole_edit(index, matches_prev, matches_next)
    }

    /// The table and the versions of the row at `key`, where this commit erased none of them.
    fn held_past_erase(&self, table: &TableName, key: &[u8]) -> Option<(&Table, &EventList)> {
        if self.erased.of(table).any(|(marked, _)| marked == key) { return None; }
        let held: &Table = self.state.tables.get(table)?;
        Some((held, held.rows.get(key)?))
    }

    /// The place in the feed of the schema event of `table`, where this commit has one.
    fn schema_event(&self, table: &TableName) -> Option<usize> {
        self.changes.get(table)?.wholesale?;
        let index = self.feed.partition_point(|event| event.change.table < *table);
        let event = self.feed.get(index)?;
        (event.change.table == *table && matches!(event.change.action, ChangeAction::Schema)).then_some(index)
    }

    /// Whether `event` of this commit is the marker of an erase that named the row of `stored`, whose storage key is `key`.
    fn marks_row(&self, event: &StoredChange, stored: &StoredChange, key: &[u8]) -> bool {
        event.row() == stored.row() && matches!(event.change.action, ChangeAction::Erased)
            && self.erased.of(&stored.change.table).any(|(erased, _)| erased == key)
    }

    /// Whether the erase behind the marker `event` ends the feed of a reader who is not told its name.
    fn ends_unnamed(&self, event: &StoredChange, scope: &ScopeFilter, starts_empty: bool) -> bool {
        let (reads, may_read) = self.erased.reads_row(&event.change.table, event.visibility.as_ref(), &event.change.place, scope);
        erase_notice(ErasedRow { reads, may_read, named: false, starts_empty }) == EraseNotice::End
    }

    /// The place of each series that holds a sample under `units` here, or an edit that put one. A later edit of the same
    /// commit can have replaced it, and then no state holds it.
    fn erased_series(&self, units: &BTreeSet<KeyId>) -> BTreeSet<(TableName, Vec<u8>)> {
        let closed = |sample: &rtdb_typed::instant::Sample| sample.is_erased(|unit| units.contains(unit));
        let held = self.state.instant_series.iter().filter(|(_, samples)| samples.values().any(|(_, sample)| closed(sample)))
            .map(|((table, place, _), _)| (table.clone(), place.clone()));
        let put = self.feed.iter().filter_map(|event| match &event.change.action {
            ChangeAction::InstantSeries(edit) if matches!(&edit.op, rtdb_typed::instant::Op::Put(sample) if closed(sample)) =>
                Some((edit.table.clone(), edit.place.clone())),
            _ => None,
        });
        held.chain(put).collect()
    }
}

/// The addresses whose versions an erase removed at one entry: each version's storage key and valid slice, by table.
/// The embedded host purges an issued erase's payloads at its commit and a family member's on settling, so an
/// `Unchanged` guard has the address and valid slice as evidence and nothing else, as the persisted host has of a
/// redacted row. An erase never changes a table as a whole.
#[derive(Clone, Default)]
struct ErasedAddresses {
    by_table: BTreeMap<TableName, Vec<(Vec<u8>, ValidTime)>>,
    /// The labels of the removed versions, by table. They tell whose feed the erase ends, and name no row.
    labels: BTreeMap<TableName, BTreeSet<Vec<u8>>>,
    /// Whether the entry settles erases another family member issued: they are not ordered on this history, so a
    /// guard whose places they touch has no evidence of when, as `inherited_erase_since` in the persisted host.
    inherited: bool,
    /// The tables of instant series that lost a sample. No event tells of it, so the feed of a reader who may hold the sample
    /// ends. The place can name a person and is not kept.
    series: BTreeSet<TableName>,
}

impl ErasedAddresses {
    fn record_series(&mut self, entry: &Entry, units: &BTreeSet<KeyId>) {
        self.series.extend(entry.erased_series(units).into_iter().map(|(table, _)| table));
    }

    /// What the erased samples say of a reader of `rows`, one entry for each table that it follows.
    fn series_erases(
        &self, at: u64, state: &State, rows: Option<&Selection>, scope: &ScopeFilter,
    ) -> impl Iterator<Item = IntervalErase> {
        self.series.iter()
            .filter(move |table| rows.is_none_or(|rows| rows.table == **table))
            .map(move |table| {
                let visibility = state.tables.get(table).and_then(|table| table.visibility.as_ref());
                let (reads, may_read) = rtdb_typed::changes::reads_erased_sample(scope, visibility);
                IntervalErase { at, reads, may_read }
            })
    }

    /// What the removed rows say of a reader of `rows`, one entry for each address that it follows.
    fn row_erases(&self, at: u64, state: &State, rows: Option<&Selection>, scope: &ScopeFilter) -> Vec<IntervalErase> {
        self.by_table.iter().filter(|(table, _)| rows.is_none_or(|rows| rows.table == **table)).flat_map(|(table, addresses)| {
            let visibility = state.tables.get(table).and_then(|table| table.visibility.as_ref());
            addresses.iter().filter_map(move |(key, _)| {
                let (place, _) = rtdb_value::place::split_key(key)?;
                if rows.is_some_and(|rows| !rows.admits_place(place)) { return None; }
                let (reads, may_read) = self.reads_row(table, visibility, place, scope);
                Some(IntervalErase { at, reads, may_read })
            })
        }).collect()
    }

    fn of(&self, table: &TableName) -> impl Iterator<Item = &(Vec<u8>, ValidTime)> + Clone {
        self.by_table.get(table).into_iter().flatten()
    }

    /// Records the address of each removed version of `key`, and the label its row carried.
    fn record<'e>(&mut self, table: &TableName, key: &[u8], visibility: &Option<ScopeTagColumn>, removed: impl Iterator<Item = &'e Event>) {
        for event in removed {
            self.by_table.entry(table.clone()).or_default().push((key.to_vec(), event.valid));
            let label = visibility.as_ref().and_then(|label| event.row()?.scope_label(&label.column));
            if let Some(label) = label { self.labels.entry(table.clone()).or_default().insert(label.to_vec()); }
        }
    }

    /// Whether the reader reads an erased row of `table` at `place`, and whether it may have read it.
    fn reads_row(&self, table: &TableName, visibility: Option<&ScopeTagColumn>, place: &[u8], scope: &ScopeFilter) -> (bool, bool) {
        rtdb_typed::changes::reads_erased_row(scope, visibility, place, Some(self.names(table, scope)))
    }

    /// Whether a label of the removed versions of `table` is one that the reader reads.
    fn names(&self, table: &TableName, scope: &ScopeFilter) -> bool {
        matches!(scope, ScopeFilter::Scoped { labels } if self.labels.get(table).is_some_and(|erased| !erased.is_disjoint(&labels.read)))
    }

    /// Whether an erase hid a row that the witness read and that its reader may have seen. It leaves no signed entry. It
    /// touches a witness at the places that the witness took rows from, and a membership at the place of its registry.
    fn reach(&self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, state: &State, scope: &ScopeFilter) -> bool {
        if self.by_table.is_empty() { return false; }
        let selection = witness.selection();
        let predicate = selection.predicate();
        let places = witness.footprint().read_places(&selection.table.table_ref());
        let took = |place: &[u8]| match &places {
            ReadPlaces::Selected => predicate.admits_place(place),
            ReadPlaces::Captured(places) => places.contains(place),
            ReadPlaces::Unknown => true,
        };
        self.hid_row(&selection.table, state, scope, took)
            || witness.footprint().memberships().any(|membership| {
                let table = &membership.section.table;
                TableName::new(&table.schema, &table.table)
                    .is_none_or(|table| self.hid_row(&table, state, scope, |place| place == membership.place.as_slice()))
            })
    }

    /// Whether a row of `table` was removed that its reader may have seen, at a place that `reads` takes.
    fn hid_row(&self, table: &TableName, state: &State, scope: &ScopeFilter, reads: impl Fn(&[u8]) -> bool) -> bool {
        let visibility = state.tables.get(table).and_then(|table| table.visibility.as_ref());
        self.of(table).any(|(key, _)| rtdb_value::place::split_key(key)
            .is_none_or(|(place, _)| reads(place) && may_hold_erased(scope, visibility, place, Some(self.names(table, scope)))))
    }
}

#[derive(Clone)]
struct StoredChange {
    // One-based native edit position before the feed is sorted. Zero for ordinary changes.
    series_ordinal: u64,
    change: RowChange,
    removal: Removal,
    visibility: Option<ScopeTagColumn>,
    column_coordinates: BTreeMap<String, u32>,
}

/// What a change needs to be shown again once an erasure reaches it or the images it ended.
#[derive(Clone, Default)]
struct Removal {
    /// The units the delete carries. A purge clears them once one is closed.
    units: BTreeSet<KeyId>,
    /// Whether one of those units was closed.
    masked: bool,
    /// Whether a predecessor slice, or the image of a put that the purge took, was masked, including after purge.
    masks_image: bool,
    /// Whether the change was a put, whose image the purge took. It is kept as a delete.
    masked_put: bool,
}

/// Orders the changes of one commit. The edits of a series keep the order of the submission, as they do in the persisted store,
/// so their order says nothing of a series that an erase takes from them.
fn sort_feed(feed: &mut [StoredChange]) {
    feed.sort_by(|left, right| {
        (&left.change.table, left.series_ordinal, &left.change.place, &left.change.id)
            .cmp(&(&right.change.table, right.series_ordinal, &right.change.place, &right.change.id))
    });
}

/// The puts of one commit to the series of one table by place and series, each with its position in the submission.
#[derive(Default)]
struct CommitPuts<'a> {
    at: u64,
    by_series: BTreeMap<(&'a [u8], &'a [u8]), Vec<(u64, &'a rtdb_typed::instant::Sample)>>,
}

impl<'a> CommitPuts<'a> {
    fn of(at: u64, feed: &'a [StoredChange], table: &TableName) -> Self {
        let mut by_series = BTreeMap::<_, Vec<_>>::new();
        for event in feed.iter().filter(|event| event.change.table == *table) {
            if let ChangeAction::InstantSeries(edit) = &event.change.action && let rtdb_typed::instant::Op::Put(sample) = &edit.op {
                by_series.entry((edit.place.as_slice(), edit.series_id.as_slice())).or_default().push((event.series_ordinal, sample));
            }
        }
        Self { at, by_series }
    }

    fn turn_to(&mut self, at: u64, feed: &'a [StoredChange], table: &TableName) {
        if self.at != at { *self = Self::of(at, feed, table); }
    }

    /// What is known of the samples under `edit`, the edit at `ordinal`, once the puts of its own commit before it are seen.
    fn cover(
        &self, edit: &rtdb_typed::instant::Edit, ordinal: u64, erased: &BTreeSet<KeyId>, mut covered: Covered,
    ) -> Covered {
        for (put, sample) in self.by_series.get(&(edit.place.as_slice(), edit.series_id.as_slice())).into_iter().flatten() {
            if engine_step::put_under(*put, ordinal, edit.op.covers(sample.at_micros)) {
                covered = engine_step::cover(covered, sample.is_erased(|unit| erased.contains(unit)));
            }
        }
        covered
    }
}

type FeedPosition = (u64, u64);

/// The images that the erases of one commit take, by the way in which the commit names them.
#[derive(Clone, Copy)]
enum Taken<'a> {
    /// The versions that the submission's own erases name.
    Own(&'a [Write]),
    /// The versions under the units of ancestors' erases that this commit resolves.
    Inherited(&'a BTreeSet<KeyId>),
}

impl Taken<'_> {
    fn takes(self, table: &TableName, key: &[u8], event: &Event) -> bool {
        match self {
            Self::Own(writes) => writes.iter().any(|write| matches!(write, Write::Erase { table: held, key: erased, versions, .. }
                if held == table && erased == key && versions.contains(&version_at(event.version)))),
            Self::Inherited(units) => event.erased(units),
        }
    }
}

#[derive(Clone, Default)]
struct KeyedHistory {
    postings: imbl::OrdMap<(TableName, Vec<u8>, KeySelector), HashRangeIndex<FeedPosition>>,
    /// The marker of each erase of a row, by the row's table and place. It can leave a column out, and then no posting of the
    /// column names the erase.
    erases: imbl::OrdMap<(TableName, Vec<u8>), imbl::OrdSet<FeedPosition>>,
}

impl KeyedHistory {
    fn capture(
        feed: &mut [StoredChange], before: &State, after: &State, registry: &WakeupRegistry, keys: &RowIidKey,
        erased: &BTreeSet<KeyId>, taken: Taken<'_>,
    ) -> Result<()> {
        let declared = Self::declared_keys(before, after, registry)?;
        if declared.is_empty() { return Ok(()); }
        for event in feed {
            let change = &event.change;
            let Some((columns, row)) = declared.get(&change.table)
                .and_then(|columns| Self::changed_row(change, before, erased).map(|row| (columns, row))) else { continue; };
            let table = change.table.table_ref();
            for column in columns {
                let name = column.column();
                let encoded = column.encode_row(&row)?;
                // A row that was deleted and put again can have another value in the column. An erase of images with different
                // values names no lane of it, and every lane of the place hears of the erase.
                if matches!(change.action, ChangeAction::Erased) && !Self::takes_only(before, change, taken, column, &encoded) { continue; }
                event.column_coordinates.insert(name.to_owned(), keys.change_column_coordinate(&table, name, &encoded));
            }
        }
        Ok(())
    }

    /// The columns that the wakeups of either state, or of the submission, read a key from.
    fn declared_keys(
        before: &State, after: &State, registry: &WakeupRegistry,
    ) -> Result<BTreeMap<TableName, Vec<rtdb_typed::changes::DeclaredWakeupKey>>> {
        rtdb_typed::submit::wakeup_lane::DeclaredWakeupKeys::from_interests(
            before.wakeups.enrollments().chain(registry.enrollments()).map(|entry| &entry.interest),
        ).bind(|table| after.tables.get(table).map(|stored| &stored.def.def))
    }

    /// The row whose columns name the lanes of `change`: the one it puts, or the newest readable one that it ended.
    fn changed_row<'a>(change: &'a RowChange, before: &'a State, erased: &BTreeSet<KeyId>) -> Option<Cow<'a, Row>> {
        if let ChangeAction::Put(row) = &change.action { return Some(Cow::Borrowed(row)); }
        if let Some(row) = change.before.first() { return Some(Cow::Borrowed(row)); }
        let table = before.tables.get(&change.table)?;
        let history = table.rows.get(&rtdb_value::place::row_key(&change.place, &change.id))?;
        history.iter().rev().filter(|event| !event.erased(erased)).find_map(|event| event.read_row(&table.def))
    }

    /// The value of the row that `event` put in `column`. An image that nobody can read has none.
    fn value_of(event: &Event, def: &Defined, column: &rtdb_typed::changes::DeclaredWakeupKey) -> Option<Vec<u8>> {
        event.read_row(def).and_then(|row| column.encode_row(&row).ok())
    }

    /// Whether every image that the erase `change` takes has the value `encoded` in `column`. A delete that it takes counts
    /// with the value of the put below it, and an image that nobody can read counts as another value.
    fn takes_only(
        before: &State, change: &RowChange, taken: Taken<'_>, column: &rtdb_typed::changes::DeclaredWakeupKey, encoded: &[u8],
    ) -> bool {
        let key = rtdb_value::place::row_key(&change.place, &change.id);
        let Some(table) = before.tables.get(&change.table) else { return false; };
        let Some(history) = table.rows.get(&key) else { return false; };
        let mut found = false;
        // The value of the newest put so far. The history is read from the oldest event on.
        let mut value = None;
        for event in history.iter() {
            if !matches!(event.operation, EventOperation::Delete(_)) {
                value = Self::value_of(event, &table.def, column);
            }
            match engine_step::taken_image(taken.takes(&change.table, &key, event), value.as_deref() == Some(encoded)) {
                TakenImage::Kept => {}
                TakenImage::Same => found = true,
                TakenImage::Other => return false,
            }
        }
        found
    }

    fn record(&mut self, version: u64, feed: &[StoredChange], keys: &RowIidKey) {
        for (index, event) in feed.iter().enumerate() {
            let change = &event.change;
            if matches!(change.action, ChangeAction::Schema) { continue; }
            if matches!(change.action, ChangeAction::Erased) {
                self.erases.entry((change.table.clone(), change.place.clone())).or_default().insert((version, index as u64 + 1));
            }
            for (selector, hash) in event.coordinates(keys) {
                self.postings.entry((change.table.clone(), change.place.clone(), selector)).or_default()
                    .insert(hash, (version, index as u64 + 1));
            }
        }
    }

    fn forget(&mut self, version: u64, feed: &[StoredChange], keys: &RowIidKey) {
        for (index, event) in feed.iter().enumerate() {
            let change = &event.change;
            if matches!(change.action, ChangeAction::Schema) { continue; }
            self.forget_erase(change, (version, index as u64 + 1));
            for (selector, hash) in event.coordinates(keys) {
                let namespace = (change.table.clone(), change.place.clone(), selector);
                if let imbl::ordmap::Entry::Occupied(mut held) = self.postings.entry(namespace) {
                    held.get_mut().remove(hash, (version, index as u64 + 1));
                    if held.get().is_empty() { held.remove(); }
                }
            }
        }
    }

    fn forget_erase(&mut self, change: &RowChange, at: FeedPosition) {
        if let imbl::ordmap::Entry::Occupied(mut held) = self.erases.entry((change.table.clone(), change.place.clone())) {
            held.get_mut().remove(&at);
            if held.get().is_empty() { held.remove(); }
        }
    }

    fn read<'a>(&'a self, selection: &KeyedSelection, after: KeyedAfter<'a>, through: u64) -> impl Iterator<Item = FeedPosition> + 'a {
        let (one, lane) = match after {
            KeyedAfter::Page(cursor) => (Some((selection.range(), cursor)), None),
            KeyedAfter::Lane(lane) => (None, Some(lane)),
        };
        let windows = one.into_iter().chain(lane.into_iter().flat_map(Lane::windows)).map(|(range, cursor)| {
            let lower = (cursor.version().0, cursor.ordinal().map_or(u64::MAX, NonZeroU64::get));
            (range, Excluded(lower))
        });
        self.postings.get(&(selection.rows().table.clone(), selection.place().to_vec(), selection.key().clone()))
            .map(|postings| postings.read_windows(windows, (through, u64::MAX))).into_iter().flatten()
    }
}

fn row_id_coordinate(keys: &RowIidKey, change: &RowChange) -> u32 {
    rtdb_value::place::with_row_key(&change.place, &change.id, |key| keys.row_coordinate(&change.table.table_ref(), key))
}

/// A sealed page cannot claim the erase exemption of a reader opening empty.
/// Its exact upper bound must fit the hold at this observation.
#[derive(Clone, Copy)]
enum FeedOpening {
    Live { empty_at: Option<u64> },
    Sealed(Timestamp),
}

impl FeedOpening {
    fn empty_at(self) -> Option<u64> {
        match self {
            Self::Live { empty_at } => empty_at,
            Self::Sealed(_) => None,
        }
    }
}

#[derive(Clone, Copy)]
enum FeedSelection<'a> {
    Ordinary(&'a Selection),
    Derived(&'a Selection),
    Keyed(&'a KeyedSelection, KeyedAfter<'a>),
}

impl<'a> FeedSelection<'a> {
    fn rows(self) -> &'a Selection {
        match self {
            Self::Ordinary(rows) | Self::Derived(rows) => rows,
            Self::Keyed(keyed, _) => keyed.rows(),
        }
    }
}

#[derive(Clone, Copy)]
enum KeyedAfter<'a> {
    Page(ChangeCursor),
    Lane(&'a Lane<ChangeCursor>),
}

#[derive(Default)]
struct Effects {
    delta: IndexDelta,
    expiry_transfers: BTreeSet<(SectionKey, VersionId)>,
    changes: BTreeMap<TableName, TableChanges>,
    erased: ErasedAddresses,
    feed: Vec<StoredChange>,
    named_globals: BTreeSet<Vec<u8>>,
    closed: BTreeSet<KeyId>,
    held: u64,
    kept_totals: BTreeSet<KeptTotalIdentity>,
}

impl rtdb_typed::changes::ValidTimeIndex for EventList {
    fn valid(&self, position: usize) -> ValidTime { self[self.len() - 1 - position].valid }
    fn meeting(&self, from: i64, to: i64) -> Vec<usize> {
        self.newest_first(usize::MAX, from, to).map(|(position, _)| position).collect()
    }
    fn earliest_newer_start(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        self.newest_first(than, from, to).min_by_key(|(_, valid)| valid.from.max(from)).map(|(position, _)| position)
    }
    fn latest_newer_end(&self, than: usize, from: i64, to: i64) -> Option<usize> {
        self.newest_first(than, from, to).max_by_key(|(_, valid)| valid.to.unwrap_or(i64::MAX).min(to)).map(|(position, _)| position)
    }
}

#[derive(Clone)]
struct Event {
    version: VersionId,
    at: u64,
    owner: [u8; 16],
    valid: ValidTime,
    operation: EventOperation,
}

#[derive(Clone)]
enum EventOperation {
    Put(Row),
    /// A delete and the units it depends on.
    Delete(BTreeSet<Vec<u8>>),
    /// A put whose image was purged.
    Erased,
}

impl EventOperation {
    fn kind(&self) -> memory_step::EventOpKind {
        match self {
            Self::Put(_) => memory_step::EventOpKind::Put,
            Self::Delete(_) => memory_step::EventOpKind::Delete,
            Self::Erased => memory_step::EventOpKind::Erased,
        }
    }
}

fn erasure_fingerprint(erased: &BTreeSet<KeyId>) -> Digest {
    static EMPTY: std::sync::OnceLock<Digest> = std::sync::OnceLock::new();
    if erased.is_empty() {
        return *EMPTY.get_or_init(|| Sha256::new().finalize().into());
    }
    erased.iter().fold(Sha256::new(), |digest, unit| digest.chain_update(unit.0)).finalize().into()
}

impl MemoryDatabase {
    pub fn create(id: [u8; 16], token_key: [u8; 32]) -> Self {
        let held = retention_hold_definition();
        let name = held.table.clone();
        let held_ref = name.table_ref();
        let mut state = State::default();
        state.insert_table(name, Table::new(
            Defined::fresh(held), Version(0), ScopeTagColumn::builtin(&held_ref).cloned(), 0,
        ));
        // The escrowed bounds' rows (SHARD-v2 R59): the commit judge writes them, readable by no label.
        for def in rtdb_typed::bound::ledger_tables() {
            state.insert_table(def.table.clone(), Table::new(
                Defined::fresh(def), Version(0), None, 0,
            ));
        }
        let mut family = purge::Family::default();
        let member = family.join(DatabaseId(id), None).expect("an empty family has no member");
        let row_iids = Arc::new(RowIidKey::derive(&token_key).expect("the embedded lineage IID subkey has a fixed admissible length"));
        Self::born(id, token_key, row_iids, BirthLine::default(), Arc::new(state), Arc::new(Mutex::new(family)), member)
    }

    fn born(
        id: [u8; 16], key: [u8; 32], row_iids: Arc<RowIidKey>, birth: BirthLine, state: Arc<State>,
        erasures: Arc<Mutex<purge::Family>>, member: Arc<purge::MemberHistory>,
    ) -> Self {
        let history: imbl::OrdMap<u64, Arc<Entry>> = [(birth.cut, Arc::new(Entry {
            state: Arc::clone(&state), delta: IndexDelta::new(), expiry_transfers: BTreeSet::new(), changes: BTreeMap::new(),
            erased: ErasedAddresses::default(), feed: Arc::default(),
        }))].into_iter().collect();
        member.remember(birth.cut, &history[&birth.cut]);
        Self {
            publication: family::Publication::default(),
            id, key, row_iids, head: birth.cut, birth, retention: retention::Retention::at(birth.cut), state, history, erasures,
            binding_proposal_window: None,
            keyed_history: KeyedHistory::default(),
            named_global_history: Shared::default(),
            receipts: imbl::OrdMap::new(), reservations: Shared::default(), reservation_limits: None,
            restores: Shared::default(), inherited_restores: Some(Shared::default()), masked_armings: Shared::default(), answers: Mutex::default(), member: Some(member),
            #[cfg(any(test, feature = "test-support"))]
            fault_hook: None,
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    /// Installs an optional deterministic fault-injection hook evaluated at read, change-feed, and
    /// submission boundaries in tests and simulations (`test-support` only).
    pub fn set_fault_hook(&mut self, hook: Option<Arc<dyn Fn(&str) -> Result<()> + Send + Sync>>) {
        self.fault_hook = hook;
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) fn check_fault(&self, op: &str) -> Result<()> {
        if let Some(hook) = &self.fault_hook {
            hook(op)?;
        }
        Ok(())
    }

    #[cfg(not(any(test, feature = "test-support")))]
    #[inline]
    pub(super) fn check_fault(&self, _op: &str) -> Result<()> {
        Ok(())
    }

    pub fn cut(&self) -> TimedCut { self.timed_cut(self.head, &self.state) }

    /// The order time of this head: no entry of the retained history is later, those that a restore took back included.
    /// No later cut takes an earlier time, a restore marker included. `None` where no entry has a time.
    pub fn order_time(&self) -> Option<OrderTime> { self.state.time.map(OrderTime::of_head) }

    /// Dependency for an exact retained cut, including masks admitted on
    /// its lineage since that cut. A feed or projection that has no row
    /// report uses this under the same publication as its answer. Normal
    /// reads carry their own observations, including on partial failures.
    pub fn custody_at(&self, position: u64) -> Result<Option<u64>> {
        let state = self.retained(position)?;
        let family = self.erasures.lock().expect("memory erase ledger");
        Ok(state.custody_edep.max(family.mask_cover(DatabaseId(self.id))?))
    }

    /// Projects the global register from the same retained state that answers row reads.
    pub fn global_generations_at(
        &self, cut: Cut, records: &[rtdb_typed::submit::GlobalRef], scope: &ScopeFilter,
    ) -> Result<rtdb_typed::submit::GlobalGenerationsAt> {
        use rtdb_typed::{fence::FenceIncarnation, submit::GlobalGenerationsAt};
        self.require_ordinary_history()?;
        match memory_step::gate_global_generations(*scope == ScopeFilter::Unrestricted, cut.database_id() == self.id) {
            memory_step::GlobalGenGate::Allowed => {}
            memory_step::GlobalGenGate::Forbidden => {
                let kind = Kind::Forbidden(rtdb_value::error::ForbiddenKind::PermissionDenied);
                return Err(Anomaly::from_code(kind.code(), "Global generations require unrestricted database read authority"));
            }
            memory_step::GlobalGenGate::WrongDatabase => {
                let kind = Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid);
                return Err(Anomaly::from_code(kind.code(), "The global generation cut belongs to another database"));
            }
        }
        let version = cut.position();
        let retained = self.retained(version)?;
        let marker = self.restores.iter().rev().map(|link| link.marker).find(|&marker| marker.0 <= version)
            .unwrap_or_default();
        Ok(GlobalGenerationsAt {
            cut: self.timed_cut(version, retained),
            incarnation: FenceIncarnation { database: DatabaseId(self.id), marker },
            entries: records.iter().map(|record| (record.clone(), retained.global_generation(record))).collect(),
        })
    }

    /// Reads the next ordered named-global changes from the current embedded snapshot.
    pub fn named_global_changes(
        &self, keys: &BTreeSet<Vec<u8>>, after: Option<rtdb_typed::submit::global_changes::Cursor>, scope: &ScopeFilter,
    ) -> Result<rtdb_typed::submit::global_changes::Page> {
        use rtdb_typed::{fence::FenceIncarnation, submit::global_changes::{Cursor, page, require_scope}};
        self.require_ordinary_history()?;
        require_scope(scope)?;
        let head = Cursor {
            position: Version(self.head),
            incarnation: FenceIncarnation {
                database: DatabaseId(self.id), marker: self.restores.last().map_or(Version(0), |link| link.marker),
            },
        };
        page(head, Version(self.retention.floor), after, keys, |key, after, through| {
            self.named_global_history.get(key).into_iter()
                .flat_map(move |history| history.range((Excluded(after), Included(through))).copied())
        })
    }

    /// Opens the virtual R97 cell for a binding key without reading the binding.
    /// The IID subkey is shared by the embedded fork family.
    pub fn binding_cell(&self, place: &[u8], subject: &Digest) -> u64 {
        let table = rtdb_typed::erase::binding::table().table_ref();
        let digest = rtdb_value::place::with_row_key(place, subject, |key| self.row_iids.row_digest(&table, key));
        u64::from_be_bytes(*digest.first_chunk().expect("a row digest contains eight bytes"))
    }

    fn timed_cut(&self, position: u64, state: &State) -> TimedCut {
        TimedCut { basis: Cut::new(self.id, position), system_time: state.time.unwrap_or(Timestamp::MIN) }
    }

    fn head_at(&self, position: u64, time: Option<Timestamp>) -> Head {
        Head { cut: LogCut { log: LogId::of(DatabaseId(self.id)), through: Version(position) }, time }
    }

    fn require_live(&self) -> Result<()> {
        if self.member.is_none() {
            let kind = Kind::NotFound(rtdb_value::error::NotFoundKind::NotFound);
            return Err(Anomaly::from_code(kind.code(), "The memory database is dropped"));
        }
        Ok(())
    }

    /// Ordinary queries carry no terminal clock. Only the exact retained
    /// read and sealed feed can inspect a succeeded or split parent.
    /// Keep family custody, purge and snapshot maintenance independent.
    fn require_ordinary_history(&self) -> Result<()> {
        self.require_live()?;
        let family = self.erasures.lock().expect("memory erase ledger");
        if let Some(seal) = family.seal_record(DatabaseId(self.id))
            && memory_w29_step::needs_retained_read(seal.retention().is_some(), seal.cut.basis.position(), self.head)
        {
            return Err(Anomaly::gone("A terminal image requires a retained read"));
        }
        Ok(())
    }

    fn basis_history(&self, position: u64) -> History {
        // The birth cut is a retained singleton below the first local frame.
        // No requested position in between can be opened as an exact cut.
        let floor = if self.birth.excludes(position) {
            self.retention.floor.max(self.birth.first().expect("a historical birth has a first frame"))
        } else {
            self.retention.floor
        };
        History::new(Cut::new(self.id, self.head), Version(floor), None)
    }

    fn basis_restores(&self) -> Vec<RestoreLink> {
        self.restore_history().rev().chain(self.inherited_restores.iter()
            .flat_map(|links| links.iter().rev().copied())
            .filter(|link| link.span().reaches(self.birth.cut))).collect()
    }

    /// No frame exists between a fork's selected cut and its first local
    /// record. Even a retained birth cannot prove a cut inside that gap.
    pub fn outside_local_line(&self, position: u64) -> bool { self.birth.excludes(position) }

    /// The same logical verdict as an exact read. This grants no access to rows.
    pub fn basis_selection(&self, position: u64) -> rtdb_history::basis::Selection {
        self.basis_history(position).selection(Version(position), &self.basis_restores())
    }

    /// The exact writer stamp of a surviving retained frame, including an
    /// inherited birth. A restore may leave physical history for a hold,
    /// so membership in the frame map alone is insufficient. This observation
    /// neither authorizes a read nor extends a terminal hold.
    pub fn retained_stamp(&self, position: u64) -> Option<TimedCut> {
        if !matches!(self.basis_selection(position), rtdb_history::basis::Selection::Admitted) {
            return None;
        }
        Some(self.timed_cut(position, &self.history.get(&position)?.state))
    }

    /// Check the full native coordinate before a host projects the time
    /// (in particular, before it drops the genesis placeholder).
    pub fn admits_stamp(&self, observed: TimedCut) -> bool {
        self.retained_stamp(observed.basis.position()) == Some(observed)
    }

    /// A lower bound must also account for an inherited restore whose cap
    /// the child does not hold. Preserve the same precedence as hosted RTDB.
    pub fn floor_selection(&self, position: u64) -> rtdb_history::basis::Selection {
        use rtdb_history::basis::Selection;
        let exact = self.basis_selection(position);
        if matches!(exact, Selection::Undone(_)) { return exact; }
        self.inherited_restores.iter().flat_map(|links| links.iter().rev())
            .find(|link| link.span().contains(position))
            .map_or(exact, |link| Selection::Undone(*link))
    }

    fn open_retained(&self, selector: BasisSelector) -> Result<OpenedBasis<&Arc<State>>> {
        self.require_live()?;
        let at = match selector { BasisSelector::Head => self.head, BasisSelector::Exact(version) => version.0 };
        self.basis_history(at).open_basis(selector, &self.basis_restores(), |cut| {
            let entry = self.history.get(&cut.position()).ok_or_else(basis_ahead)?;
            Ok((entry.state.time, &entry.state))
        })
    }

    fn retained(&self, position: u64) -> Result<&State> {
        Ok(self.open_retained(BasisSelector::Exact(Version(position)))?.into_coverage().as_ref())
    }

    /// A historical selection needs a control frame above the parent root
    /// before the child can order writes. A direct head copy already starts there.
    pub fn fork(&self, id: [u8; 16], at: u64, token_key: [u8; 32], share: ForkShare<'_>) -> Result<Self> {
        self.require_detached_lifecycle()?;
        if at < self.head { return self.fork_with_birth(id, at, token_key, share); }
        let basis = self.open_retained(BasisSelector::Exact(Version(at)))?;
        let at = basis.cut().position();
        let retained = basis.into_coverage();
        let mut family = self.erasures.lock().expect("memory erase ledger");
        self.fork_locked(id, at, token_key, share, retained, &mut family, None)
    }

    /// A sealed member passes on only what its seal covers, and only while its hold lasts.
    fn admit_fork(&self, at: u64, family: &mut purge::Family, now: Option<Timestamp>) -> Result<()> {
        if !self.publication.may_link() {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "Detach the single-writer snapshot before adding a family member"));
        }
        let id = DatabaseId(self.id);
        let terminal = family.terminal(id).map(|cut| cut.basis.position());
        let held = now.and_then(|clock| family.observe_terminal(id, clock)).is_some_and(|seal| seal.forkable());
        match family_step::fork_access(at, terminal, held) {
            family_step::ForkAccess::HoldEnded => Err(Anomaly::gone("The terminal hold has ended")),
            family_step::ForkAccess::PastSeal => Err(basis_ahead()),
            family_step::ForkAccess::Open => Ok(()),
        }
    }

    fn fork_locked(&self, id: [u8; 16], at: u64, token_key: [u8; 32], share: ForkShare<'_>,
        retained: &Arc<State>, family: &mut purge::Family, now: Option<Timestamp>,
    ) -> Result<Self> {
        self.admit_fork(at, family, now)?;
        let mut state = self.inherited_state(family, retained, share)?;
        self.pass_on_deadlines(Arc::make_mut(&mut state), id, at, share)?;
        let member = family.join(DatabaseId(id), Some((DatabaseId(self.id), Version(at))))?;
        let inherits = memory_w29_step::inherits_restores(
            matches!(share, ForkShare::Branch(_)), matches!(share, ForkShare::Branch(Some(_))),
        );
        let reported = if inherits { self.reported_through(at, self.head) } else { None };
        let birth = BirthLine { cut: at, root: self.head, reported };
        let mut child = Self::born(id, token_key, Arc::clone(&self.row_iids), birth, state, Arc::clone(&self.erasures), member);
        child.inherited_restores = inherits.then(|| Shared(Arc::new(self.inherited_through(self.head))));
        child.reservation_limits = self.reservation_limits;
        child.binding_proposal_window = self.binding_proposal_window;
        #[cfg(any(test, feature = "test-support"))]
        {
            child.fault_hook = self.fault_hook.clone();
        }
        child.purge_inherited(&family.closed_units(DatabaseId(id)));
        self.pass_on_receipts(&mut child, at, share, family);
        self.retention.fork(at, &mut child.retention);
        Ok(child)
    }

    /// A filtered child can lack the rows that a recorded answer tells of, so there a key may be decided once more.
    fn pass_on_receipts(&self, child: &mut Self, at: u64, share: ForkShare<'_>, family: &purge::Family) {
        if engine_step::keeps_receipts(matches!(share, ForkShare::Branch(_)), !matches!(share, ForkShare::Branch(None))) {
            child.receipts = self.receipts_through(at);
            child.redact_receipts(family);
        }
    }

    /// The state that a child is born with, before the deadlines pass on.
    fn inherited_state(&self, family: &purge::Family, retained: &Arc<State>, share: ForkShare<'_>) -> Result<Arc<State>> {
        let mut state = Arc::clone(retained);
        // No epoch the parent published is reused, at the inherited cut or any later one.
        Arc::make_mut(&mut state).epochs = Arc::new(self.state.epochs.advanced_all());
        if state.generation_floors != self.state.generation_floors {
            Arc::make_mut(&mut state).generation_floors = self.state.generation_floors.clone();
        }
        self.reflect_into(Arc::make_mut(&mut state), family, retained)?;
        let through = state.time.unwrap_or(Timestamp::MIN);
        if state.carries.settled.values().any(|time| *time > through) {
            let state = Arc::make_mut(&mut state);
            Arc::make_mut(&mut state.carries).cap(through);
        }
        if matches!(share, ForkShare::Branch(_)) && state.has_exempt_tables() { Arc::make_mut(&mut state).empty_exempt_tables(); }
        if let ForkShare::Branch(Some(filter)) = share {
            admit_fork_filter(filter)?;
            Arc::make_mut(&mut state).inherit(filter)?;
        }
        Ok(state)
    }

    /// Settles in `state`, a copy of `retained`, the erases of the lineage that it does not reflect yet.
    fn reflect_into(&self, state: &mut State, family: &purge::Family, retained: &State) -> Result<()> {
        if let Cow::Owned(reflected) = family.reflect(DatabaseId(self.id), retained)? {
            state.carries = Arc::new(reflected);
        }
        Ok(())
    }

    /// Gives the deadlines and wakeups of `state` to the child `id` that goes on with the database, and ends them in a branch.
    fn pass_on_deadlines(&self, state: &mut State, id: [u8; 16], at: u64, share: ForkShare<'_>) -> Result<()> {
        use rtdb_history::succession::{Owed, Succession};

        if state.wakeups.is_empty() && state.deadlines.is_empty() { return Ok(()); }
        let succession = match share {
            ForkShare::Branch(_) => Succession::Branch,
            ForkShare::Continue => Succession::Continue,
        };
        if succession.takes_over(Owed::RowDeadlines) {
            let birth = Sha256::new_with_prefix(b"rtdb/embedded-deadline-birth/v1\0")
                .chain_update(self.id).chain_update(id).chain_update(at.to_be_bytes()).finalize().into();
            state.continue_deadlines(DatabaseId(id), birth, Version(at), &self.masked_armings)?;
        } else {
            state.end_deadlines();
        }
        Ok(())
    }

    /// Purges what the lineage erased from a child that nobody read yet.
    fn purge_inherited(&mut self, erased: &BTreeSet<KeyId>) {
        if erased.is_empty() { return; }
        self.purge_payloads(erased);
        // No reader of the child has a cursor before its birth, so nothing there has to name an erased row.
        for at in ended_rows::EndedRows::at_floor(&self.history).drop_from(&mut self.history) {
            if let Some(member) = &self.member { member.remember(at, &self.history[&at]); }
        }
        self.state = Arc::clone(&self.history[&self.head].state);
    }

    pub fn restore(&mut self, cap: u64, time: Timestamp) -> Result<TimedCut> {
        self.restore_with_copy(cap, time, None).map(|(marker, _)| marker)
    }

    /// The copy is born at the pre-restore head. The last fallible step is
    /// registering it after every restore check and before either head is published.
    pub fn restore_with_copy(
        &mut self, cap: u64, time: Timestamp, keep: Option<family::KeptCopy>,
    ) -> Result<(TimedCut, Option<Self>)> {
        self.require_detached_lifecycle()?;
        self.restore_member(cap, time, keep)
    }

    /// Whether a restore to `selected` undoes anything, or the refusal of one that cannot be made.
    fn rewinds(&self, selected: family::transition::FamilyCut) -> Result<bool> {
        match self.restore_target(selected) {
            family_step::RestoreTarget::Unchanged => Ok(false),
            family_step::RestoreTarget::Rewind(_) => Ok(true),
            family_step::RestoreTarget::Exhausted => Err(Anomaly::from_code(
                Kind::Incorrect(IncorrectKind::Invalid).code(), "Restore position exhausted",
            )),
            family_step::RestoreTarget::Retired | family_step::RestoreTarget::Invalid => Err(basis_ahead()),
        }
    }

    /// A restore to the head changes nothing, and still keeps the copy that it was asked for.
    fn stay_restored(&self, keep: Option<family::KeptCopy>) -> Result<(TimedCut, Option<Self>)> {
        let mut family = self.erasures.lock().expect("memory erase ledger");
        self.require_open(&family)?;
        let copy = self.kept_copy(keep, &mut family)?;
        Ok((self.cut(), copy))
    }

    fn require_open(&self, family: &purge::Family) -> Result<()> {
        if family.open(DatabaseId(self.id)) { Ok(()) } else { Err(Anomaly::gone("The memory database is sealed")) }
    }

    /// The branch that keeps the head a restore leaves.
    fn kept_copy(&self, keep: Option<family::KeptCopy>, family: &mut purge::Family) -> Result<Option<Self>> {
        keep.map(|child| self.fork_with_birth_locked(
            child.id, self.head, child.token_key, ForkShare::Branch(None), family, None,
        )).transpose()
    }

    /// The retained state with what a restore never takes back, before its deadlines are settled.
    fn rewound_state(&self, retained: &State, family: &purge::Family) -> Result<State> {
        let mut state = retained.clone();
        state.keep_surviving(&self.state);
        state.generation_floors = self.state.generation_floors.clone();
        self.reflect_into(&mut state, family, retained)?;
        state.keep_exempt_carries(&self.state, &family.reflect(DatabaseId(self.id), &self.state)?);
        Ok(state)
    }

    fn restore_member(
        &mut self, cap: u64, time: Timestamp, keep: Option<family::KeptCopy>,
    ) -> Result<(TimedCut, Option<Self>)> {
        let basis = self.open_retained(BasisSelector::Exact(Version(cap)))?;
        let cap = basis.cut().position();
        let retained = basis.into_coverage().as_ref();
        let selected = family::transition::FamilyCut { database: self.id, position: cap, time: retained.time };
        if !self.rewinds(selected)? { return self.stay_restored(keep); }
        // A lane that is pending at the cap would have to tell again what lies below the floor.
        if let Some(after) = engine_step::lost_wakeup(retained.wakeup_history_after().map(|after| after.0), self.retention.floor) {
            self.retained(after)?;
        }
        let family = Arc::clone(&self.erasures);
        let mut family = family.lock().expect("memory erase ledger");
        self.require_open(&family)?;
        let reading = retained.time;
        let cap_time = reading.unwrap_or(Timestamp::MIN);
        self.state.require_exempt_defined_by(cap)?;
        let mut state = self.rewound_state(retained, &family)?;
        let marker = self.next_cut(time)?;
        let erased = family.closed_units(DatabaseId(self.id));
        self.restore_deadlines(&mut state, cap, marker, &erased)?;
        state.end_shown_erased(time, &erased);
        state.time = Some(time);
        state.incarnation = engine_step::next_incarnation(self.state.incarnation);
        // The epochs never rewind with the state: every one advances from the head's, so none a client observed recurs.
        state.epochs = Arc::new(self.state.epochs.advanced_all());
        let changes = self.state.tables.keys().chain(state.tables.keys()).map(|table| (table.clone(), TableChanges {
            wholesale: Some(Version(marker)), ..TableChanges::default()
        })).collect();
        let copy = self.kept_copy(keep, &mut family)?;
        self.restores.push(RestoreLink { cap: Version(cap), marker: Version(marker), cap_time: reading, marker_commit: Some(time) });
        self.undo_after(cap, cap_time);
        self.publish(marker, state, Effects { changes, ..Effects::default() }, &ancestry::Step::Restored(cap));
        Ok((self.cut(), copy))
    }

    /// Drops what the embedded host keeps beside its history of the cuts after `cap`.
    fn undo_after(&mut self, cap: u64, cap_time: Timestamp) {
        self.named_global_history.retain(|_, history| {
            history.retain(|version| version.0 <= cap);
            !history.is_empty()
        });
        // Undone cuts cannot answer reads, but a hold must still capture them
        // until reclaim removes the corresponding history entries.
        self.answers.get_mut().expect("memory answer holds").clear();
        self.reservations.clear();
        self.undo_receipts(cap);
        self.retention.end_undone(cap, cap_time);
        if rtdb_effects::buggify!("typed_memory.restore.eager_receipt_reclaim", 150_000) {
            let _ = self.reclaim_expired_receipts();
        }
    }

    /// The receipts of the decisions at or below the retained cut `at`, for a child born there. Its state holds what they
    /// applied, so none of their keys is decided again. A decision above the cut is not in the child, and its key is free.
    fn receipts_through(&self, at: u64) -> imbl::OrdMap<rtdb_value::retry_identity::RetryIdentity, MemoryReceipt> {
        let mut receipts = self.receipts.clone();
        for (key, receipt) in &self.receipts {
            if receipt.position().0 > at { receipts.remove(key); }
        }
        receipts
    }

    /// The receipts a restore to `cap` undid keep their key occupied but no longer answer their outcome: an undone receipt
    /// reads exactly as a redacted one, at its recorded position (`spec/history.allium` `UndoneReceiptReadsAsRedacted`), so a
    /// retry is `RetryUnverifiable` there and never decided afresh. The durable host answers the same from the row its
    /// restore left in place (`find_receipt_at`). A receipt already redacted keeps that answer, which is the same one; a receipt at or
    /// below the cap survives.
    fn undo_receipts(&mut self, cap: u64) {
        for (key, receipt) in &self.receipts.clone() {
            let position = receipt.position();
            if memory_step::receipt_undone_by_restore(position.0, cap) {
                self.receipts.insert(key.clone(), MemoryReceipt::Redacted { position });
            }
        }
    }

    /// Drops expired bounded receipts (live, redacted, or undone) whose embedded horizon has been reached by
    /// this database's witnessed lower bound. Perpetual receipts are never dropped.
    pub fn reclaim_expired_receipts(&mut self) -> usize {
        let Some(floor) = self.retention.witnessed_lower() else { return 0; };
        let before = self.receipts.len();
        for key in self.receipts.clone().keys().filter(|key| key.expired(Some(floor))) {
            self.receipts.remove(key);
        }
        before - self.receipts.len()
    }

    /// End writer admission while retaining readable cuts and the obligation to purge inherited copies.
    pub fn seal(&mut self) -> Result<TimedCut> {
        self.require_live()?;
        self.publication.require_standalone()?;
        let record = family::transition::Terminal { cut: self.cut(), route: family::transition::TerminalRoute::Frozen, expired: false };
        Ok(self.erasures.lock().expect("memory erase ledger").seal(DatabaseId(self.id), record))
    }

    /// Only a detached standalone engine can release its history here.
    /// A directory must retire the identity and the ledger lease together.
    pub fn drop_database(&mut self) -> Result<()> {
        self.require_detached_lifecycle()?;
        self.clear_member();
        Ok(())
    }

    fn clear_member(&mut self) {
        let family = Arc::clone(&self.erasures);
        let _family = family.lock().expect("memory erase ledger");
        self.state = Arc::default();
        self.history.clear();
        self.keyed_history = KeyedHistory::default();
        self.answers.get_mut().expect("memory answer holds").clear();
        self.receipts.clear();
        self.reservations.clear();
        self.retention = retention::Retention::default();
        self.masked_armings.clear();
        self.restores.clear();
        self.inherited_restores = None;
        self.member = None;
    }

    /// Selected images after the exclusive cursor, bounded even inside one commit.
    pub fn changes(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        self.ordinary_changes(None, cursor, through, limits, selection, scope)
    }

    /// The pages of [`Self::changes`] for a reader who held no row, sample or answer of this database when its feed opened.
    /// `opened` is the head at that time, the same for each page of the feed. An erase at or below it does not end the feed,
    /// because each page is read after it and shows nothing that it took. An erase above it ends the feed. A reader who
    /// starts again and still holds rows of an earlier feed uses [`Self::changes`].
    pub fn changes_holding_nothing(
        &self, opened: Version, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        if opened.0 > self.head { return Err(basis_ahead()); }
        self.ordinary_changes(Some(opened.0), cursor, through, limits, selection, scope)
    }

    fn ordinary_changes(
        &self, opened: Option<u64>, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &Selection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        let normalized = if selection.filter.as_ref().is_some_and(rtdb_typed::filter::Filter::contains_place_set) {
            Some(selection.literal_union().ok_or_else(|| Anomaly::from_code(rtdb_typed::errors::INVALID_PREDICATE,
                "An indexed place set is followed through a witnessed interest"))?)
        } else { None };
        let selection = normalized.as_ref().unwrap_or(selection);
        self.read_change_page(FeedOpening::Live { empty_at: opened }, cursor, through, limits, Some(FeedSelection::Ordinary(selection)), ValidSelect::All, scope)
    }

    /// The original receipts in a key hash range of one logical place.
    pub fn keyed_changes(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, selection: &KeyedSelection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        self.require_keyed_coverage(selection, cursor)?;
        self.read_change_page(FeedOpening::Live { empty_at: None }, cursor, through, limits,
            Some(FeedSelection::Keyed(selection, KeyedAfter::Page(cursor))), ValidSelect::All, scope)
    }

    /// A lane page seeks every constituent frontier of the guarded lane that will consume it.
    pub fn keyed_lane_changes(
        &self, lane: &Lane<ChangeCursor>, through: Option<u64>, limits: ChangeLimits, selection: &KeyedSelection, scope: &ScopeFilter,
    ) -> Result<Changes> {
        if !memory_step::lane_within_selection(
            u64::from(lane.range().start()), lane.range().end(), u64::from(selection.range().start()), selection.range().end(),
        ) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "The wakeup lane is outside the keyed feed range"));
        }
        self.require_keyed_coverage(selection, lane.retained_after())?;
        self.read_change_page(FeedOpening::Live { empty_at: None }, lane.retained_after(), through, limits,
            Some(FeedSelection::Keyed(selection, KeyedAfter::Lane(lane))), ValidSelect::All, scope)
    }

    fn require_keyed_coverage(&self, selection: &KeyedSelection, after: ChangeCursor) -> Result<()> {
        self.require_ordinary_history()?;
        if let KeySelector::DeclaredColumn(_) = selection.key()
            && !self.state.wakeups.enrollments().any(|entry| {
                entry.interest.table == selection.rows().table
                    && entry.interest.keyed().is_some_and(|keyed| keyed.key() == selection.key())
                    && ChangeCursor::Commit(entry.enrolled_at.previous_or_first()) <= after
            })
        {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::UnindexedTx).code(),
                "The declared key was not indexed from the requested cursor"));
        }
        Ok(())
    }

    /// The latest whole-row updates in the covered interval, under the ordinary change feed's authority and mask.
    pub fn latest_rows(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits, rows: &PlaceFamilyRows, scope: &ScopeFilter,
    ) -> Result<Changes> {
        self.require_ordinary_history()?;
        let selection = rows.selection();
        if self.state.tables.get(&selection.table).is_some_and(|table| table.def.def.valid_time()) {
            return Err(Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(),
                "A latest-rows interest requires a table without valid time"));
        }
        let mut page = self.change_page(cursor, through, limits, Some(selection), ValidSelect::All, scope)?;
        if let Changes::Page { groups, .. } = &mut page {
            retain_latest_rows(groups, |event| {
                // The put stands for the earlier changes of its row that the page leaves out too.
                event.replaced = Replaced::NotStated;
                event.change.coalescing_key()
            });
        }
        Ok(page)
    }

    /// The restore as a marker for a cursor in `[cap, at)`. An erase that the restore undid the batch of stays applied, and
    /// the feed that resumes after the marker never tells of it: the feed of a reader at the cap who may hold its row ends,
    /// and there is no marker. A feed that names no rows may depend on every table.
    fn past_restore(
        &self, after: u64, (cap, at): (u64, u64), starts_empty: bool, opened: Option<u64>, rows: Option<&Selection>, scope: &ScopeFilter,
    ) -> Option<PastRestore> {
        PastRestore::inside(after, cap, at)
            .or_else(|| PastRestore::new(starts_empty, &self.interval_erases((cap, at), opened, rows, scope)))
    }

    /// Whether the history no longer holds every version after the cursor. This engine drops history by version alone.
    fn is_feed_expired(&self, after: u64) -> bool {
        rtdb_typed::changes::expired_by_version(after, self.retention.floor)
    }

    /// Whether `cursor` stands inside the commit at the floor and that commit is told to nobody any more. The cut stays, so a
    /// follower that is done with the commit goes on.
    fn is_told_no_more(&self, cursor: ChangeCursor) -> bool {
        memory_step::is_told_no_more(
            cursor.ordinal().is_some(), cursor.version().0, self.retention.floor, self.history[&self.retention.floor].feed.is_empty(),
        )
    }

    /// The end of a feed at `cursor` for the reader of `scope`.
    fn expired_feed(&self, cursor: ChangeCursor, scope: &ScopeFilter, why: WhyEnded) -> ExpiredFeed {
        let whole = *scope == ScopeFilter::Unrestricted;
        let end = feed_end(whole, cursor.version().0, cursor.ordinal().is_some(), self.head, why);
        let time = |at: u64| self.history.get(&at).and_then(|entry| entry.state.time);
        let last_restore = self.restore_history().rev().find(|link| link.marker.0 <= end.at())
            .map(|link| LastRestore { cap: link.cap, at: link.marker, cap_time: link.cap_time });
        ExpiredFeed { end, time: if whole { time(end.at()) } else { None }, last_restore }
    }

    /// Every erase of `(cap, at]` that removed a row of `rows`, or of any table without them. A reader who held nothing at
    /// `opened` is listed at an erase up to there as one who never read what it took.
    fn interval_erases(&self, (cap, at): (u64, u64), opened: Option<u64>, rows: Option<&Selection>, scope: &ScopeFilter) -> IntervalErases {
        let mut erases = Vec::new();
        for (&erased_at, entry) in self.history.range((Excluded(cap), Included(at))) {
            erases.extend(entry.erased.series_erases(erased_at, &entry.state, rows, scope));
            erases.extend(entry.erased.row_erases(erased_at, &entry.state, rows, scope));
        }
        for erase in erases.iter_mut().filter(|erase| engine_step::told_before_opening(erase.at, opened)) {
            (erase.reads, erase.may_read) = (false, false);
        }
        IntervalErases::whole(cap, at, erases)
    }

    fn change_page(
        &self, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits,
        selection: Option<&Selection>, valid: ValidSelect, scope: &ScopeFilter,
    ) -> Result<Changes> {
        self.read_change_page(FeedOpening::Live { empty_at: None }, cursor, through, limits, selection.map(FeedSelection::Derived), valid, scope)
    }

    /// The slices that a row still holds at the commit `at`, put again beside `told`, the event of the commit as a reader gets
    /// it. An event that names the row as erased ends every slice that a follower holds of it, and the marker comes only at the
    /// version of the erase. The event of the erase itself is that marker, and its puts follow it in the history.
    #[allow(clippy::too_many_arguments)]
    fn put_again_beside(
        &self, at: u64, stored: &StoredChange, told: &RowChange, rows: &Selection, valid: ValidSelect, scope: &ScopeFilter,
        erased: &BTreeSet<KeyId>, time: Timestamp, def: Option<&rtdb_typed::model::TableDef>,
    ) -> Result<Vec<Selected>> {
        if !matches!(told.action, ChangeAction::Erased) { return Ok(Vec::new()); }
        let RowChange { table, place, id, .. } = &stored.change;
        let Some((held, events)) = self.history[&at].held_past_erase(table, &rtdb_value::place::row_key(place, id)) else { return Ok(Vec::new()) };
        let visibility = stored.visibility.as_ref();
        let access = scope.for_table(visibility.is_some());
        let origin = if access == RowAccess::All { PutOrigin::Again } else { PutOrigin::Unstated };
        held.surviving(events, |event| event.erased(erased)).into_iter()
            .filter(|row| access.admits(visibility.and_then(|label| row.scope_label(&label.column))))
            .filter_map(|row| {
                let put = RowChange {
                    table: table.clone(), place: place.clone(), id: id.clone(), before: Vec::new(), action: ChangeAction::Put(row),
                };
                put.select_valid(rows, valid, true, time.0, def, origin, std::convert::identity::<Row>).transpose()
            })
            .collect()
    }

    /// Whether the change `stored` of the commit `at` is told with its key. Only an edit of a series that shows no sample may
    /// not be.
    fn names_series<'a>(
        &'a self, at: u64, stored: &StoredChange, erased: &BTreeSet<KeyId>, puts: &mut CommitPuts<'a>,
    ) -> bool {
        let ChangeAction::InstantSeries(edit) = &stored.change.action else { return true };
        if shows_sample(edit, erased) { return true; }
        let put = matches!(edit.op, rtdb_typed::instant::Op::Put(_));
        let marked = self.history.range(at..).any(|(_, entry)| entry.erased.series.contains(&edit.table));
        let mut covered = self.covered_before(at, edit, erased);
        covered.reached |= marked;
        if !covered.stands && !erased.is_empty() {
            puts.turn_to(at, &self.history[&at].feed, &edit.table);
            covered = puts.cover(edit, stored.series_ordinal, erased, covered);
        }
        names_series(RemovalSeen { altered: put || edit.lost_key(marked), erased: covered.reached, stands: covered.stands })
    }

    /// What is known of the samples that `edit` covers in the state before the commit `at`.
    fn covered_before(&self, at: u64, edit: &rtdb_typed::instant::Edit, erased: &BTreeSet<KeyId>) -> Covered {
        let key = (edit.table.clone(), edit.place.clone(), edit.series_id.clone());
        let before = self.history.range(..at).next_back().and_then(|(_, entry)| entry.state.instant_series.get(&key));
        let mut covered = Covered { stands: false, reached: false };
        let Some(((first, last), live)) = edit.op.extent().zip(before) else { return covered };
        for (_, (_, sample)) in live.range(first..=last) {
            covered = engine_step::cover(covered, sample.is_erased(|unit| erased.contains(unit)));
        }
        covered
    }

    /// The last version of a page after `cursor` that holds rows of one table alone: the one before the next commit
    /// through `through` that ends the table, unless the page starts at that commit.
    fn before_drop(&self, table: &TableName, cursor: ChangeCursor, through: u64) -> u64 {
        let first = memory_step::before_drop_first_version(cursor.version().0, cursor.ordinal().is_some());
        if first >= through { return through; }
        let generation = |entry: &Entry| entry.state.tables.get(table).map(|table| table.generation);
        self.history.range((Excluded(first), Included(through)))
            .filter(|(_, entry)| entry.changes.get(table).is_some_and(|changes| changes.wholesale.is_some()))
            .find_map(|(&at, entry)| {
                let (&before, previous) = self.history.range(..at).next_back()?;
                let held = generation(previous)?;
                (generation(entry) != Some(held)).then_some(before)
            })
            .unwrap_or(through)
    }

    /// Whether a later erase of the row that `stored` changed at `at` ends a feed of a declared column, because its marker is
    /// in another range. A row that was deleted and put again can have another value in the column.
    fn erased_off_the_range(
        &self, keyed: &KeyedSelection, at: u64, stored: &StoredChange, scope: &ScopeFilter, starts_empty: bool,
    ) -> bool {
        let KeySelector::DeclaredColumn(column) = keyed.key() else { return false };
        if matches!(stored.change.action, ChangeAction::Schema) { return false; }
        let row = row_id_coordinate(&self.row_iids, &stored.change);
        let Some(point) = rtdb_domain::cell::KeyHashRange::new(row, u64::from(row) + 1) else { return false };
        let key = rtdb_value::place::row_key(&stored.change.place, &stored.change.id);
        let table = &stored.change.table;
        let later = self.keyed_history.postings.get(&(table.clone(), stored.change.place.clone(), KeySelector::RowId))
            .map(|postings| postings.read_windows(std::iter::once((point, Excluded((at, u64::MAX)))), (self.head, u64::MAX)));
        later.into_iter().flatten().any(|(at, ordinal)| {
            let entry = &self.history[&at];
            let event = &entry.feed[(ordinal - 1) as usize];
            let followed = event.column_coordinates.get(column).map(|hash| keyed.range().contains(*hash));
            engine_step::marker_elsewhere(entry.marks_row(event, stored, &key), followed)
                && entry.ends_unnamed(event, scope, starts_empty)
        })
    }

    /// The erases of a row of `place` in the commits of `(after, through]` that name no lane of `key`, in order.
    fn unnamed_erases<'a>(
        &'a self, table: &TableName, place: &[u8], key: &'a KeySelector, after: u64, through: u64,
    ) -> impl DoubleEndedIterator<Item = (u64, &'a StoredChange)> + 'a {
        let column = match key {
            KeySelector::DeclaredColumn(column) if after < through => Some(column),
            KeySelector::DeclaredColumn(_) | KeySelector::RowId => None,
        };
        column.and_then(|column| Some((column, self.keyed_history.erases.get(&(table.clone(), place.to_vec()))?))).into_iter()
            .flat_map(move |(column, erases)| {
                erases.range((Excluded((after, u64::MAX)), Included((through, u64::MAX))))
                    .map(move |&(at, ordinal)| (at, &self.history[&at].feed[(ordinal - 1) as usize]))
                    .filter(move |(_, event)| !event.column_coordinates.contains_key(column))
            })
    }

    /// The schema events of `table` in the commits of the range, in order.
    fn schema_events<'a>(
        &'a self, table: &'a TableName, start: Bound<u64>, skip: usize, through: u64,
    ) -> impl Iterator<Item = FeedPosition> + 'a {
        let resumed = if let Included(first) = start { Some(first) } else { None };
        self.history.range((start, Included(through))).filter_map(move |(&at, entry)| {
            let index = entry.schema_event(table)?;
            (!engine_step::told_already(resumed, at, index, skip)).then_some((at, index as u64 + 1))
        })
    }

    /// One authority for row pages, witness-only advancement and registration
    /// catch-up. Check expiry before selecting a restore, and test its erases
    /// before granting permission to resume after the marker.
    fn admit_feed_span(
        &self, opening: FeedOpening, cursor: ChangeCursor, through: Option<u64>, window: u64,
        rows: Option<&Selection>, scope: &ScopeFilter,
    ) -> Result<FeedSpan<u64>> {
        self.check_fault("changes")?;
        self.admit_opening(opening, through)?;
        let after = cursor.version().0;
        let upper = match self.feed_upper(cursor, through, window, scope)? {
            FeedSpan::Covered(upper) => upper,
            ended => return Ok(ended),
        };
        match feed_window(after, upper, self.restores.iter().rev(), |link| (link.cap.0, link.marker.0)) {
            FeedWindow::Restored(restore) if memory_w29_step::finishes_cap(restore.cap.0, after, cursor.ordinal().is_some()) =>
                Ok(FeedSpan::Covered(restore.cap.0)),
            FeedWindow::Restored(restore) => Ok(self.restored_span(*restore, opening, cursor, rows, scope)),
            FeedWindow::Through(through) => Ok(FeedSpan::Covered(through)),
        }
    }

    /// Whether the member serves feeds of this kind through the bound asked for.
    fn admit_opening(&self, opening: FeedOpening, through: Option<u64>) -> Result<()> {
        match opening {
            FeedOpening::Live { .. } => self.require_ordinary_history(),
            FeedOpening::Sealed(now) => {
                self.require_live()?;
                if !self.observe_terminal(now).is_some_and(|seal| seal.admits(through.unwrap_or(self.head))) {
                    return Err(Anomaly::gone("No retained terminal image"));
                }
                Ok(())
            }
        }
    }

    /// The upper bound of the interval after `cursor`, before any restore cuts it, or the end of an expired feed.
    fn feed_upper(&self, cursor: ChangeCursor, through: Option<u64>, window: u64, scope: &ScopeFilter) -> Result<FeedSpan<u64>> {
        let after = cursor.version().0;
        let invalid = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid change page bound");
        let upper = match memory_step::decide_feed_bounds(
            after, self.head, self.is_feed_expired(after), self.is_told_no_more(cursor), through, window,
        ) {
            memory_step::FeedBoundsVerdict::Expired => {
                return Ok(FeedSpan::Expired(self.expired_feed(cursor, scope, WhyEnded::Unread { readable: self.retention.floor })));
            }
            memory_step::FeedBoundsVerdict::Ahead => return Err(basis_ahead()),
            memory_step::FeedBoundsVerdict::InvalidBound => return Err(invalid()),
            memory_step::FeedBoundsVerdict::Window(upper) => upper,
        };
        if self.birth.excludes(after) || through.is_some_and(|at| self.birth.excludes(at)) {
            return Err(invalid());
        }
        // A numeric page limit can land inside the inherited gap. There
        // is exactly one local control frame to visit on the other side.
        let upper = if self.birth.excludes(upper) {
            self.first_frame_position().ok_or_else(invalid)?
        } else { upper };
        Ok(FeedSpan::Covered(upper))
    }

    /// Where a reader goes on past `restore`, or its end where the restore undid something erased since.
    fn restored_span(
        &self, restore: RestoreLink, opening: FeedOpening, cursor: ChangeCursor, rows: Option<&Selection>, scope: &ScopeFilter,
    ) -> FeedSpan<u64> {
        let after = cursor.version().0;
        let starts_empty = memory_w29_step::starts_empty(after, cursor.ordinal().is_some());
        let Some(past) = self.past_restore(
            after, (restore.cap.0, restore.marker.0), starts_empty, opening.empty_at(), rows, scope,
        ) else {
            return FeedSpan::Expired(self.expired_feed(cursor, scope, WhyEnded::Erased));
        };
        let cap_time = if past.cap() == restore.cap.0 { restore.cap_time } else { self.history.get(&past.cap()).and_then(|entry| entry.state.time) };
        FeedSpan::Restored(LastRestore { cap: Version(past.cap()), at: Version(past.at()), cap_time })
    }

    /// A witness-only cursor and an all-table reader can depend on any
    /// table. Both ask about the same interval before inspecting its catalog.
    /// Only readers starting empty may supply the head at which they opened.
    pub fn feed_span(
        &self, after: Version, through: Option<Version>, opened_empty: Option<Version>, scope: &ScopeFilter,
    ) -> Result<FeedSpan<FeedCatalog<'_>>> {
        if opened_empty.is_some_and(|opened| opened.0 > self.head) { return Err(basis_ahead()); }
        let span = self.admit_feed_span(
            FeedOpening::Live { empty_at: opened_empty.map(|at| at.0) }, ChangeCursor::Commit(after), through.map(|at| at.0), CHANGE_WINDOW, None, scope,
        )?;
        Ok(span.map(|at| {
            let state = &self.history[&at].state;
            FeedCatalog { through: self.timed_cut(at, state), state }
        }))
    }

    /// Certify the entire registration gap, even if longer than a page.
    /// A cap inside the gap is itself the next cursor to judge. A restore
    /// at a cap equal to the inclusive end is left for the live page.
    /// The returned first touch, if present, lies in `(basis, cursor]`.
    pub fn witness_gap(
        &self, registration: &RegisteredWitness, basis: Version, cursor: Version, scope: &ScopeFilter, now: Timestamp,
    ) -> Result<FeedSpan<Option<Version>>> {
        registration.0.evidence.check_context(self.id, self.state.incarnation, scope)?;
        if basis.0 < registration.0.evidence.cut().basis.position() { return Err(DerivedReadToken::invalid()); }
        match self.gap_boundary(basis.0, cursor.0, scope)? {
            FeedSpan::Expired(ended) => Ok(FeedSpan::Expired(ended)),
            FeedSpan::Restored(marker) => Ok(FeedSpan::Restored(marker)),
            FeedSpan::Covered(end) if end == cursor.0 =>
                Ok(FeedSpan::Covered(self.touched_in_gap(registration, basis, cursor, scope, now)?)),
            FeedSpan::Covered(_) => Err(DerivedReadToken::invalid()),
        }
    }

    /// The span of the registration gap, read on past a cap inside it.
    fn gap_boundary(&self, basis: u64, cursor: u64, scope: &ScopeFilter) -> Result<FeedSpan<u64>> {
        let span = |from| self.admit_feed_span(FeedOpening::Live { empty_at: None }, ChangeCursor::Commit(Version(from)), Some(cursor), u64::MAX, None, scope);
        match span(basis)? {
            FeedSpan::Covered(cap) if cap < cursor => span(cap),
            other => Ok(other),
        }
    }

    /// The first touch of the witness in the certified gap `(basis, cursor]`.
    fn touched_in_gap(
        &self, registration: &RegisteredWitness, basis: Version, cursor: Version, scope: &ScopeFilter, now: Timestamp,
    ) -> Result<Option<Version>> {
        let touch = self.witness_changes(registration, scope, now)?;
        match memory_w29_step::gap_touch(touch.map(|at| at.0), basis.0, cursor.0) {
            GapTouch::Stale => Err(DerivedReadToken::invalid()),
            GapTouch::At(at) => Ok(Some(Version(at))),
            GapTouch::Untouched => Ok(None),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn read_change_page(
        &self, opening: FeedOpening, cursor: ChangeCursor, through: Option<u64>, limits: ChangeLimits,
        selection: Option<FeedSelection<'_>>, valid: ValidSelect, scope: &ScopeFilter,
    ) -> Result<Changes> {
        let opened = opening.empty_at();
        let through = match self.admit_feed_span(opening, cursor, through, CHANGE_WINDOW, selection.map(FeedSelection::rows), scope)? {
            FeedSpan::Covered(through) => through,
            FeedSpan::Restored(LastRestore { cap, at, cap_time }) => return Ok(Changes::Restored { cap, at, cap_time }),
            FeedSpan::Expired(ended) => return Ok(Changes::Expired(ended)),
        };
        let after = cursor.version().0;
        let ended = || Ok(Changes::Expired(self.expired_feed(cursor, scope, WhyEnded::Erased)));
        let invalid = || Anomaly::from_code(Kind::Incorrect(IncorrectKind::Invalid).code(), "Invalid change page bound");
        let start = match cursor.ordinal() {
            Some(ordinal) => {
                let entry = self.history.get(&after);
                if !memory_step::valid_feed_ordinal(entry.is_some(), ordinal.get(), entry.map_or(0, |e| e.feed.len())) {
                    return Err(invalid());
                }
                Included(after)
            }
            None => Excluded(after),
        };
        let Some(selection) = selection else {
            return Ok(Changes::Page { through: self.timed_cut(through, &self.history[&through].state),
                cursor: ChangeCursor::Commit(Version(through)), groups: Vec::new(), range_completeness: Vec::new() });
        };
        // The page after a drop reads the name again, under its next definition.
        let through = self.before_drop(&selection.rows().table, cursor, through);
        type Candidates<'a> = Box<dyn Iterator<Item = (FeedPosition, Timestamp, &'a StoredChange)> + 'a>;
        let (rows, candidates): (&Selection, Candidates<'_>) = match selection {
            FeedSelection::Ordinary(rows) | FeedSelection::Derived(rows) => (rows, Box::new(self.history.range((start, Included(through))).flat_map(|(&at, entry)| {
                let skip = if at == after { cursor.ordinal().map_or(0, |ordinal| ordinal.get() as usize) } else { 0 };
                entry.feed.iter().enumerate().skip(skip).map(move |(index, event)| {
                    ((at, index as u64 + 1), entry.state.time.expect("a logged change has a system time"), event)
                })
            }))),
            FeedSelection::Keyed(keyed, after) => {
                let skip = cursor.ordinal().map_or(0, |ordinal| ordinal.get() as usize);
                // A definition has no key, so every key range of the table is told of it.
                let mut defined = self.schema_events(&keyed.rows().table, start, skip, through).peekable();
                let mut keys = self.keyed_history.read(keyed, after, through).peekable();
                let positions = std::iter::from_fn(move || {
                    let schema = defined.peek().is_some_and(|schema| keys.peek().is_none_or(|key| schema < key));
                    if schema { defined.next() } else { keys.next() }
                });
                (keyed.rows(), Box::new(positions.map(|(at, ordinal)| {
                    let entry = &self.history[&at];
                    ((at, ordinal), entry.state.time.expect("a logged change has a system time"), &entry.feed[(ordinal - 1) as usize])
                })))
            }
        };
        let def = self.history[&through].state.tables.get(&rows.table).map(|table| &table.def.def);
        if matches!(
            memory_step::check_series_feed(
                def.is_some_and(|def| def.instant_series()), valid == ValidSelect::All, matches!(selection, FeedSelection::Keyed(..)),
            ),
            memory_step::SeriesFeedCheck::Invalid
        ) {
            return Err(invalid());
        }
        // No row of a dropped table is left to project.
        if let Some(def) = def {
            rows.check_projection(def)?;
        }
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        let starts_empty = after == 0 && cursor.ordinal().is_none();
        let holds_nothing_of = |at: u64| rtdb_typed::changes::holds_nothing_of(after, cursor.ordinal().is_some(), opened, at);
        for (&at, entry) in self.history.range((start, Included(through))) {
            for IntervalErase { reads, may_read, .. } in entry.erased.series_erases(at, &entry.state, Some(rows), scope) {
                if erase_notice(ErasedRow { reads, may_read, starts_empty: holds_nothing_of(at), named: false }) == EraseNotice::End {
                    return ended();
                }
            }
        }
        let mut budget = NativeBudget::new(limits);
        let mut groups: Vec<ChangeGroup<ReceiptedChange>> = Vec::new();
        let mut next = ChangeCursor::Commit(Version(through));
        let mut puts = CommitPuts::default();
        for ((at, ordinal), time, stored) in candidates {
            if stored.change.table != rows.table { continue; }
            if let FeedSelection::Keyed(keyed, _) = selection && self.erased_off_the_range(keyed, at, stored, scope, starts_empty) {
                return ended();
            }
            // An edit that lost its place can be of any place, so a reader of the table is told of it or ends. A reader of labels
            // who opened empty ends too: an earlier page can have given him the sample that the edit replaced.
            if let ChangeAction::InstantSeries(edit) = &stored.change.action && edit.names_no_series() {
                let (reads, may_read) = rtdb_typed::changes::reads_erased_sample(scope, stored.visibility.as_ref());
                match erase_notice(ErasedRow { reads, may_read, starts_empty, named: true }) {
                    EraseNotice::Show => {}
                    EraseNotice::Pass => continue,
                    EraseNotice::End => return ended(),
                }
            }
            let Some(Selected { change, replaced }) = stored.select(rows, valid, scope, &erased, time, def, (&self.history[&at], at), self.names_series(at, stored, &erased, &mut puts))? else {
                if rows.admits_place(&stored.change.place) && stored.ends_feed(scope, &self.history[&at].erased, holds_nothing_of(at)) {
                    return ended();
                }
                continue;
            };
            let ordinal = NonZeroU64::new(ordinal).expect("one-based event ordinal");
            let receipt = ChangeReceipt { commit: Cut::new(self.id, at), ordinal };
            let clear_point = self.state.tables.get(&rows.table).is_some_and(|table| {
                table.defined_at.0 < at && stored.change.clear_point(&table.def.def, &rows.projection)
            });
            let transition = if memory_step::admits_feed_transition(
                matches!(selection, FeedSelection::Ordinary(_)),
                at == after && cursor.ordinal().is_some(),
                scope.for_table(stored.visibility.is_some()) == RowAccess::All,
                stored.removal.masks_image,
                stored.removal.masked,
                stored.removal.units.is_empty(),
                clear_point,
                self.history[&at].sole_edit(ordinal, &stored.change),
            ) {
                change.transition(rows, valid, receipt.commit, 0, &ordinal.get().to_be_bytes())
            } else {
                None
            };
            let again = self.put_again_beside(at, stored, &change, rows, valid, scope, &erased, time, def)?;
            let charge = again.iter().fold(change_bytes(&change), |bytes, held| bytes.saturating_add(change_bytes(&held.change)));
            let new_group = groups.last().is_none_or(|group| group.at.0 != at);
            if !budget.reserve(groups.len() + usize::from(new_group), charge) {
                let Some(last) = groups.last() else {
                    return Err(Anomaly::overloaded(Overload::ChangeFeedBytes, "A change exceeds the hard native page byte limit"));
                };
                next = if new_group {
                    ChangeCursor::Commit(last.at)
                } else {
                    last.events.last().expect("a group holds an event").receipt.cursor()
                };
                break;
            }
            if new_group {
                groups.push(ChangeGroup { at: Version(at), events: Vec::new() });
            }
            let group = groups.last_mut().expect("current group");
            group.events.push(ReceiptedChange { receipt, change, transition, replaced });
            group.events.extend(again.into_iter().map(|Selected { change, replaced }| ReceiptedChange { receipt, change, transition: None, replaced }));
        }
        let through = next.version().0;
        if let FeedSelection::Keyed(keyed, _) = selection {
            for (at, stored) in self.unnamed_erases(&rows.table, keyed.place(), keyed.key(), after, through) {
                let (reads, may_read) = self.history[&at].erased.reads_row(&rows.table, stored.visibility.as_ref(), &stored.change.place, scope);
                if erase_notice(ErasedRow { reads, may_read, named: false, starts_empty }) == EraseNotice::End { return ended(); }
            }
        }
        if next.ordinal().is_some() && let Some(partial) = groups.last_mut() {
            for event in &mut partial.events { event.transition = None; }
        }
        let range_completeness = match selection {
            FeedSelection::Ordinary(rows) | FeedSelection::Derived(rows) => range_completeness(rows, next.version(), next.ordinal().is_some()).collect(),
            FeedSelection::Keyed(_, _) => Vec::new(),
        };
        Ok(Changes::Page { through: self.timed_cut(through, &self.history[&through].state), cursor: next, groups, range_completeness })
    }

    pub fn next_expiry(&self) -> Option<Timestamp> {
        self.require_ordinary_history().ok()?;
        self.state.expiries.iter().next().map(|(at, _, _)| Timestamp(*at))
    }

    /// One bounded page of the live expiry index at a retained cut, ordered by expiry, table and storage key.
    /// Keep the cut and inclusive witnessed cutoff fixed when continuing after the last returned entry.
    pub fn expired_keys(&self, at: u64, through: Timestamp, after: Option<&ExpiryEntry>) -> Result<Vec<ExpiryEntry>> {
        self.require_ordinary_history()?;
        use std::ops::Bound::{Excluded, Unbounded};

        let state = self.retained(at)?;
        let from = after.map_or(Unbounded, |entry| Excluded((entry.expires, entry.table.clone(), entry.key.clone())));
        Ok(state.expiries.range((from, Unbounded))
            .take_while(|(expires, _, _)| !rtdb_typed::model::expiry_live_at(Some(*expires), through.0))
            .take(SWEEP_PAGE_SIZE)
            .map(|(expires, table, key)| ExpiryEntry { table: table.clone(), key: key.clone(), expires: *expires })
            .collect())
    }

    pub fn register_witness(&self, sealed: &[u8], scope: &ScopeFilter) -> Result<RegisteredWitness> {
        self.require_ordinary_history()?;
        self.admit_witness_interest(WitnessInterest::new(self.open_witness(sealed)?, None, false), scope)
    }

    pub fn register_positioned_witness(&self, sealed: &[u8], scope: &ScopeFilter) -> Result<RegisteredWitness> {
        self.require_ordinary_history()?;
        self.admit_witness_interest(WitnessInterest::new(self.open_witness(sealed)?, None, true), scope)
    }

    pub async fn register_indexed_interest(
        &self, selection: IndexedSelection, cursor: ChangeCursor, scope: &ScopeFilter, budget: usize, now: Timestamp, positioned: bool,
    ) -> Result<RegisteredWitness> {
        self.require_ordinary_history()?;
        let at = cursor.version().0.checked_sub(u64::from(cursor.ordinal().is_some())).ok_or_else(DerivedReadToken::invalid)?;
        let state = self.retained(at)?;
        let cut = self.timed_cut(at, state);
        let id = DatabaseId(self.id);
        let (erased, carries) = {
            let family = self.erasures.lock().expect("memory erase ledger");
            (family.closed_units(id), family.reflect(id, state)?)
        };
        let definitions = state.definitions.as_ref();
        let source = source::MemorySections::new(self, cut, scope, state, &carries, &erased);
        let mut budget = source::Budget::new(budget);
        let interest = selection.capture(&source, definitions, cut, self.state.incarnation, scope, now, positioned, &mut budget).await?;
        self.admit_witness_interest(interest, scope)
    }

    pub fn register_held_witness(
        &self, sealed: &[u8], recipe: Option<&[u8]>, scope: &ScopeFilter, positioned: bool,
    ) -> Result<RegisteredWitness> {
        self.require_ordinary_history()?;
        let sealer = TokenSealer::new(self.id);
        let address = sealer.open::<AnswerReadToken>(0, &self.key, GuardToken::open(sealed)?)?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = recipe.map(|recipe| sealer.open::<AnswerRecipeToken>(0, &self.key, recipe)).transpose()?;
        let ledger = self.erasures.lock().expect("memory erase ledger");
        let erased = ledger.closed_units(DatabaseId(self.id));
        let answers = self.answers.lock().expect("memory answer holds");
        let held = answers.get(&handle).ok_or_else(AnswerReadToken::invalid)?;
        let check_erasure = |erasure: &AnswerErasure, _: rtdb_value::coord::Version| erasure.check(|unit| erased.contains(unit), |_, _| false);
        let (witness, filter) = RecordedAnswer::open_live_witness(
            handle, &held.body, recipe.as_ref().map(|recipe| recipe.as_slice()), check_erasure,
        )?;
        self.admit_witness_interest(WitnessInterest::new(witness, filter, positioned), scope)
    }

    fn admit_witness_interest(&self, interest: WitnessInterest, scope: &ScopeFilter) -> Result<RegisteredWitness> {
        let footprint = interest.evidence.footprint();
        if footprint.place_census_premise().is_some() || footprint.place_census_range_premise().is_some() {
            return Err(DerivedReadToken::invalid());
        }
        interest.evidence.check_context(self.id, self.state.incarnation, scope)?;
        self.retained(interest.evidence.cut().basis.position()).map_err(|_| DerivedReadToken::invalid())?;
        Ok(RegisteredWitness(interest))
    }

    fn open_recorded_answer(&self, sealed: &[u8], recipe: &[u8], erased: &BTreeSet<KeyId>) -> Result<RecordedAnswer> {
        let sealer = TokenSealer::new(self.id);
        let address = sealer.open::<AnswerReadToken>(0, &self.key, GuardToken::open(sealed)?)?;
        let handle = AnswerHandle::from_bytes(&address)?;
        let recipe = sealer.open::<AnswerRecipeToken>(0, &self.key, recipe)?;
        self.retained(handle.position).map_err(|_| AnswerReadToken::invalid())?;
        let answers = self.answers.lock().expect("memory answer holds");
        let held = answers.get(&handle).ok_or_else(AnswerReadToken::invalid)?;
        held.erasure.check(|unit| erased.contains(unit), |_, _| false)?;
        RecordedAnswer::open_recorded(handle, &held.body, &recipe)
    }

    /// Evaluate an existing registration using the same ordered footprint matcher as the durable feed.
    pub fn witness_changes(&self, registration: &RegisteredWitness, scope: &ScopeFilter, now: Timestamp) -> Result<Option<Version>> {
        self.witness_verdict(registration, scope, now).map(WitnessVerdict::invalidated)
    }

    /// Judge an existing registration at `now` and, while it holds, name the first instant time alone can invalidate it.
    pub fn witness_verdict(&self, registration: &RegisteredWitness, scope: &ScopeFilter, now: Timestamp) -> Result<WitnessVerdict> {
        self.require_ordinary_history()?;
        let witness = &registration.0.evidence;
        witness.check_context(self.id, self.state.incarnation, scope)?;
        let erased = self.erasures.lock().expect("memory erase ledger").closed_units(DatabaseId(self.id));
        self.judge_witness(witness, Use::Live, scope, now, false, &erased)
    }

    pub fn positioned_witness_changes(
        &self, registration: &RegisteredWitness, cursor: ChangeCursor, limits: ChangeLimits, scope: &ScopeFilter, now: Timestamp,
    ) -> Result<WitnessChanges> {
        let invalidated = self.witness_changes(registration, scope, now)?;
        let interest = &registration.0;
        if let Some(at) = invalidated
            && interest.drained(cursor.version().0, cursor.ordinal().is_some(), at.0)
        {
            return Ok(WitnessChanges::Invalidated(at));
        }
        let page = self.change_page(cursor, invalidated.map(|at| at.0), limits,
            interest.rows(), interest.evidence.selection().valid, scope)?;
        Ok(WitnessChanges::Page(page))
    }

    fn open_witness(&self, sealed: &[u8]) -> Result<WitnessEvidence<WitnessSelection, SummaryWitness>> {
        let payload = TokenSealer::new(self.id).open::<DerivedReadToken>(0, &self.key, GuardToken::open(sealed)?)?;
        WitnessEvidence::decode(&payload)
    }

    fn match_witness(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, use_as: Use, scope: &ScopeFilter, now: Timestamp,
        aggregate_page: bool, erased: &BTreeSet<KeyId>,
    ) -> Result<Option<Version>> {
        self.judge_witness(witness, use_as, scope, now, aggregate_page, erased).map(WitnessVerdict::invalidated)
    }

    fn judge_witness(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, use_as: Use, scope: &ScopeFilter, now: Timestamp,
        aggregate_page: bool, erased: &BTreeSet<KeyId>,
    ) -> Result<WitnessVerdict> {
        let since = witness.cut().basis.position();
        let basis = self.retained(since).map_err(|_| DerivedReadToken::invalid())?;
        let mut matcher = witness.footprint().matcher(use_as);
        let selection = witness.selection();
        let predicate = selection.predicate();
        let mut clock = if use_as == Use::Live { self.summary_clock(witness, basis, scope, erased) } else { None };
        let total = basis.tables.get(&selection.table).and_then(|table| {
            let label = table.visibility.as_ref().map(|label| label.column.as_str());
            TotalBasis::of_witness(witness, &predicate, &table.def.def, table.generation, scope.for_table(label.is_some()), label)
        });
        let case = WitnessCase::judged_case(witness, &predicate, scope, aggregate_page, clock.is_some());
        for (&at, entry) in self.history.range((std::ops::Bound::Excluded(since), std::ops::Bound::Included(self.head))) {
            if self.fold_commit(&case, at, entry, total.as_ref(), clock.as_mut(), &mut matcher) == Effect::Recheck {
                return Ok(WitnessVerdict::Invalidated(Version(at)));
            }
        }
        // Time alone can still invalidate the witness at the judged head; a stable verdict names the first such instant.
        Ok(match &mut clock {
            Some(clock) => self.clock_verdict(witness, basis, now, clock, &mut matcher),
            None => self.boundary_verdict(&case, use_as, now, erased, &mut matcher),
        })
    }

    /// Folds the commit at `at` into `matcher`, and into the clock of a live total.
    fn fold_commit(
        &self, case: &WitnessCase<'_>, at: u64, entry: &Entry, total: Option<&TotalBasis<'_>>, clock: Option<&mut SummaryClock>,
        matcher: &mut DerivedMatcher<SummaryWitness>,
    ) -> Effect {
        if case.rereads(at, entry) { return Effect::Recheck; }
        let mut writes = entry.unfolded_writes();
        let Some(clock) = clock else {
            return matcher.commit(&writes, |section, signed| case.admits_signed(entry, section, signed));
        };
        for (section, entries) in writes.to_mut() {
            entries.retain(|signed| case.admits_signed(entry, section, signed));
        }
        let window = case.witness.selection().valid.section_window();
        let kept = case.witness.footprint().kept_counts(&writes, window, |section, place, time, _| {
            if !total.is_some_and(|total| total.carries_at(place)) { return None; }
            entry.state.carries.kept_counts.get(&(section.clone(), place.to_vec(), time)).copied()
        });
        clock.commit(self.timed_cut(at, &entry.state).system_time, writes.into_owned(), kept, matcher)
    }

    /// The verdict at the head for a live total, whose clock goes on to `now`.
    fn clock_verdict(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, basis: &State, now: Timestamp, clock: &mut SummaryClock,
        matcher: &mut DerivedMatcher<SummaryWitness>,
    ) -> WitnessVerdict {
        let admission = witness.footprint().total_time().filter(|time| time.frame.moving_valid_time)
            .and_then(|time| time.recheck_at)
            .filter(|_| basis.tables.get(&witness.selection().table).is_some_and(|table| {
                maintained_keys(&table.def, table.generation, witness.cut().system_time.0).any(|(_, projection, _, key)| {
                    witness.footprint().summary_section() == Some(&key)
                        && rtdb_typed::index_projection::groups_kept_erasures(&projection)
                })
            }))
            .map(|at| at.0);
        let rechecked = clock.advance(now, matcher) == Effect::Recheck;
        if memory_w33_step::clock_ended(rechecked, admission, now.0) {
            return WitnessVerdict::Invalidated(Version(self.head));
        }
        WitnessVerdict::Stable { recheck_at: memory_w33_step::next_recheck(clock.next().map(|at| at.0), admission).map(Timestamp) }
    }

    /// The verdict at the head for an answer that no clock follows: the first end of one of its rows decides.
    fn boundary_verdict(
        &self, case: &WitnessCase<'_>, use_as: Use, now: Timestamp, erased: &BTreeSet<KeyId>,
        matcher: &mut DerivedMatcher<SummaryWitness>,
    ) -> WitnessVerdict {
        let footprint = case.witness.footprint();
        let boundary = match (footprint.total_time(), footprint.row_scope()) {
            (Some(time), _) => time.recheck_at,
            (None, Some((_, expiry))) => expiry,
            (None, None) => {
                // A guard asks only whether an instant up to `now` ended the answer.
                let until = memory_w33_step::asked_until(use_as == Use::Unchanged, now.0).map(Timestamp);
                self.first_expiry(case.witness, matcher, case.valid, case.scope, until, erased)
            }
        };
        if memory_step::witness_boundary_invalidated(boundary.map(|at| at.0), now.0) {
            WitnessVerdict::Invalidated(Version(self.head))
        } else {
            WitnessVerdict::Stable { recheck_at: boundary }
        }
    }

    /// The first instant, up to `until`, at which the end of a row by time alone changes the answer of `witness`.
    /// `matcher` holds the commits up to the head. The rows are those of the head: one put since the witness can end
    /// before every row that the read saw.
    fn first_expiry(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, matcher: &mut DerivedMatcher<SummaryWitness>,
        valid: ValidSelect, scope: &ScopeFilter, until: Option<Timestamp>, erased: &BTreeSet<KeyId>,
    ) -> Option<Timestamp> {
        let selection = witness.selection();
        let table = self.state.tables.get(&selection.table)?;
        let predicate = selection.predicate();
        // A member of a registry can lie outside the named places. The footprint holds the ranges of its place.
        let members = witness.footprint().memberships().next().is_some();
        let access = scope.for_table(table.visibility.is_some());
        let from = (witness.cut().system_time.0.saturating_add(1), Vec::new());
        self.state.expiries_by_table.get(&selection.table)?.range(from..)
            .take_while(|(expiry, _)| engine_step::within_walk(*expiry, until.map(|until| until.0)))
            .find_map(|(expiry, key)| {
                table.visible(table.rows.get(key)?, |event| event.erased(erased))
                    .filter(|(row, _)| engine_step::can_end_answer(
                        row.expires == Some(*expiry), members || predicate.admits_place(&row.place), valid.admits(&row.valid), table.admits(access, row),
                    ))
                    .find_map(|(row, _)| rtdb_typed::witness_expiry::ends_answer(
                        witness.footprint(), matcher, &table.def, table.generation, row.into_owned(), self.head,
                    ))
            })
    }

    fn summary_clock(
        &self, witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, basis: &State, scope: &ScopeFilter,
        erased: &BTreeSet<KeyId>,
    ) -> Option<SummaryClock> {
        let footprint = witness.footprint();
        let section = footprint.summary_section()?;
        let selection = witness.selection();
        let table = basis.tables.get(&selection.table)?;
        let target = index_targets(&table.def, table.generation, witness.cut().system_time.0).find(|target| target.key == *section)?;
        let access = scope.for_table(table.visibility.is_some());
        let cut = witness.cut();
        let start = footprint.summary_frame(section, cut).live_at;
        let moving = footprint.total_time().is_some_and(|time| time.frame.moving_valid_time);
        let slices = Self::clock_slices(witness, table, &target, access, (start, erased), Self::clocked_keys(witness, basis, table, (!moving).then_some(start)));
        let kept = if moving { Self::kept_counts(witness, basis, table, access) } else { Vec::new() };
        footprint.summary_clock(cut, selection.valid.section_window(), slices, kept)
    }

    /// The entries of the rows at `keys` that live at `start` and that no closed unit hides.
    fn clock_slices(
        witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, table: &Table,
        target: &rtdb_index::derive::IndexTarget<'_, rtdb_typed::model::ColumnDef>, access: RowAccess<'_>,
        (start, erased): (Timestamp, &BTreeSet<KeyId>), keys: BTreeSet<&Vec<u8>>,
    ) -> Vec<rtdb_index::section::SignedEntry> {
        let mut slices = Vec::new();
        for events in keys.into_iter().filter_map(|key| table.rows.get(key)) {
            for (row, event) in table.visible(events, |event| event.erased(erased)) {
                if row.live_at(start.0) && table.admits(access, &row) {
                    rtdb_typed::index_projection::summary_slice(target, row.into_owned(), event.version, witness.cut(), &mut slices);
                }
            }
        }
        slices
    }

    /// The keys whose rows can change a total as time goes on: those that end after `ends_after`, or every one of its places
    /// where the valid time of the total moves too.
    fn clocked_keys<'t>(
        witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, basis: &'t State, table: &'t Table, ends_after: Option<Timestamp>,
    ) -> BTreeSet<&'t Vec<u8>> {
        let Some(start) = ends_after else {
            return witness.footprint().summary_places().flat_map(|place| {
                let (from, to) = rtdb_typed::seek::place_rows(&place);
                table.rows.range::<Vec<u8>, _>(from..to).map(|(key, _)| key)
            }).collect();
        };
        basis.expiries_by_table.get(&witness.selection().table).into_iter()
            .flat_map(|expiries| expiries.range((start.0.saturating_add(1), Vec::new())..))
            .filter_map(|(expiry, key)| (*expiry > start.0).then_some(key)).collect()
    }

    /// The counts that the ended rows of the witnessed places left up to its cut.
    fn kept_counts(
        witness: &WitnessEvidence<WitnessSelection, SummaryWitness>, basis: &State, table: &Table, access: RowAccess<'_>,
    ) -> Vec<KeptCount> {
        let footprint = witness.footprint();
        let predicate = witness.selection().predicate();
        let label = table.visibility.as_ref().map(|label| label.column.as_str());
        let Some(section) = footprint.summary_section() else { return Vec::new() };
        let Some(total) = TotalBasis::of_witness(witness, &predicate, &table.def.def, table.generation, access, label) else { return Vec::new() };
        let places: BTreeSet<_> = footprint.summary_places().collect();
        let mut kept = Vec::new();
        for place in places.into_iter().filter(|place| total.carries_at(place)) {
            let lo = (section.clone(), place.clone(), Timestamp::MIN);
            let hi = (section.clone(), place.clone(), witness.cut().system_time);
            kept.extend(basis.carries.kept_counts.range(lo..=hi).map(|((_, _, time), count)| KeptCount::new(&place, *time, *count)));
        }
        kept
    }
}

struct Sha256Writer {
    digest: Sha256,
    buf: [u8; 512],
    len: usize,
}

impl Sha256Writer {
    #[inline]
    fn new(digest: Sha256) -> Self { Self { digest, buf: [0; 512], len: 0 } }

    #[inline]
    fn finalize(mut self) -> Digest {
        if self.len != 0 {
            self.digest.update(&self.buf[..self.len]);
        }
        self.digest.finalize().into()
    }
}

impl std::io::Write for Sha256Writer {
    #[inline]
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let avail = self.buf.len() - self.len;
        if bytes.len() <= avail {
            self.buf[self.len..self.len + bytes.len()].copy_from_slice(bytes);
            self.len += bytes.len();
        } else {
            if self.len != 0 {
                self.digest.update(&self.buf[..self.len]);
                self.len = 0;
            }
            if bytes.len() >= self.buf.len() {
                self.digest.update(bytes);
            } else {
                self.buf[..bytes.len()].copy_from_slice(bytes);
                self.len = bytes.len();
            }
        }
        Ok(bytes.len())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        if self.len != 0 {
            self.digest.update(&self.buf[..self.len]);
            self.len = 0;
        }
        Ok(())
    }
}

fn fingerprint(submit: &Submit, cover: Option<u64>) -> Result<Digest, Refusal> { decided::Identity::of(submit)?.fingerprint(cover) }

impl Event {
    fn row(&self) -> Option<&Row> {
        match &self.operation {
            EventOperation::Put(row) => Some(row),
            EventOperation::Delete(_) | EventOperation::Erased => None,
        }
    }

    /// The units an erase finds this version by.
    fn units(&self) -> Option<&BTreeSet<Vec<u8>>> {
        match &self.operation {
            EventOperation::Put(row) => Some(&row.units),
            EventOperation::Delete(units) => Some(units),
            EventOperation::Erased => None,
        }
    }

    /// The digests of the `units` entries that find this version: those of its units and of its span.
    fn posted(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        let span = self.row().and_then(rtdb_typed::seek::span_of).map(|span| rtdb_typed::seek::span_digest(span));
        self.units().into_iter().flatten().map(|unit| KeyId::of(unit).0).chain(span)
    }

    /// What the history holds of this version, without the erase masks.
    fn stored(&self) -> EventOp {
        match self.operation {
            EventOperation::Put(_) => EventOp::Put,
            EventOperation::Delete(_) => EventOp::Delete,
            EventOperation::Erased => EventOp::Redacted,
        }
    }

    /// Whether a closed unit masks this version. A masked delete is still a delete.
    fn erased(&self, erased: &BTreeSet<KeyId>) -> bool {
        self.units().is_some_and(|units| carries_any(units, erased))
    }

    fn sight(&self, erased: &BTreeSet<KeyId>) -> PriorSight {
        engine_step::prior_sight(
            matches!(self.operation, EventOperation::Put(_)), self.erased(erased), matches!(self.operation, EventOperation::Delete(_)),
        )
    }

    /// The image that an edit over this version replaces. A delete left none.
    fn prior_image(&self, erased: &BTreeSet<KeyId>) -> Option<PriorImage<&Self>> {
        match self.sight(erased) {
            PriorSight::Readable => Some(PriorImage::Readable(self)),
            PriorSight::Masked => Some(PriorImage::Masked),
            PriorSight::Gone => None,
        }
    }

    fn origin(&self, database: [u8; 16]) -> AdapterOrigin {
        AdapterOrigin::Committed { database: (self.owner != database).then_some(self.owner), position: self.at }
    }

    fn image(&self, def: &Defined) -> Option<Image> {
        let mut row = self.backfilled_row(def)?.into_owned();
        if let Ok(written) = i64::try_from(self.at) {
            row.columns.insert(rtdb_typed::model::WRITTEN_COLUMN.to_owned(), Value::Int64(written));
        }
        Some(Image { row, version: self.version })
    }

    fn stored_row(&self, def: &Defined) -> Option<Row> {
        self.read_row(def).map(Cow::into_owned)
    }

    /// The event is already shared across snapshots. Borrow its payload until the
    /// definition or the surviving interval actually changes what the reader sees.
    fn read_row(&self, def: &Defined) -> Option<Cow<'_, Row>> {
        let mut row = self.backfilled_row(def)?;
        if def.def.reads_written() && let Ok(written) = i64::try_from(self.at) {
            row.to_mut().columns.insert(rtdb_typed::model::WRITTEN_COLUMN.to_owned(), Value::Int64(written));
        }
        Some(row)
    }

    fn backfilled_row(&self, def: &Defined) -> Option<Cow<'_, Row>> {
        let mut row = Cow::Borrowed(self.row()?);
        if !def.added.is_empty() {
            for column in &def.def.columns {
                if let Some(backfill) = &column.backfill
                    && def.predates(&column.name, Some(self.at))
                    && !row.columns.contains_key(&column.name)
                {
                    row.to_mut().columns.insert(column.name.clone(), backfill.clone());
                }
            }
        }
        Some(row)
    }

    fn stored_slice(&self, def: &Defined, valid: ValidTime) -> Option<Cow<'_, Row>> {
        let mut row = self.read_row(def)?;
        if row.valid != valid { row.to_mut().valid = valid; }
        Some(row)
    }
}

/// Fold before filtering so a hidden put or delete still covers older versions.
/// A complete newest event needs neither a coverage map nor a result vector.
fn visible_slices<'e>(mut events: impl Iterator<Item = &'e Event>) -> impl Iterator<Item = (ValidTime, &'e Event)> {
    let (single, slices) = match events.next() {
        Some(last) if last.valid == ValidTime::ALWAYS => (Some((last.valid, last)), Vec::new()),
        Some(last) => {
            let edits = std::iter::once(last).chain(events).map(|event| (event.valid, Some(event)));
            (None, prior_images(edits, ValidTime::ALWAYS))
        }
        None => (None, Vec::new()),
    };
    single.into_iter().chain(slices)
}

/// Like [`visible_slices`], checking the tail slot directly so atemporal and
/// single-version histories never construct an `imbl::Vector` iterator.
#[inline]
fn visible_slices_of(events: &EventList) -> impl Iterator<Item = (ValidTime, &Event)> {
    let last = events.last();
    let (is_always, from, to) = last.map_or((false, 0, None), |e| (e.valid == ValidTime::ALWAYS, e.valid.from, e.valid.to));
    let (single, slices) = match memory_step::decide_slice_path(events.len(), is_always, from, to) {
        memory_step::SliceFastPath::Empty | memory_step::SliceFastPath::SingleEmpty => (None, Vec::new()),
        memory_step::SliceFastPath::Always | memory_step::SliceFastPath::SingleNonEmpty => {
            (last.map(|e| (e.valid, e)), Vec::new())
        }
        memory_step::SliceFastPath::Multi => {
            let edits = events.iter().rev().map(|event| (event.valid, Some(event)));
            (None, prior_images(edits, ValidTime::ALWAYS))
        }
    };
    single.into_iter().chain(slices)
}

type Slice<'e> = (ValidTime, &'e Event);

/// The slices that an edit over `valid` can meet. A row with one version has at most one, which stands apart.
fn edited_slices(events: &EventList, valid: ValidTime) -> (Option<Slice<'_>>, Vec<Slice<'_>>) {
    match events.last() {
        None => (None, Vec::new()),
        Some(last) if last.valid == ValidTime::ALWAYS => (Some((last.valid, last)), Vec::new()),
        Some(last) if events.len() == 1 =>
            (engine_step::slice_nonempty(last.valid.from, last.valid.to).then_some((last.valid, last)), Vec::new()),
        Some(_) => (None, slices_under(events, valid)),
    }
}

/// The slices of the versions that an edit over `valid` can meet, each with its full extent.
fn slices_under(events: &EventList, valid: ValidTime) -> Vec<Slice<'_>> {
    if engine_step::reads_whole_history(valid == ValidTime::ALWAYS, valid.from) {
        return prior_images(events.iter().rev().map(|event| (event.valid, Some(event))), ValidTime::ALWAYS);
    }
    let (from, to) = span(valid);
    prior_images(events.window(from, to).map(|event| (event.valid, Some(event))), ValidTime::ALWAYS)
}

impl StoredChange {
    /// An erase of one key: the marker that clears it over all valid time, then every slice it still holds.
    /// The marker keeps the surviving images only to admit a reader of one, who otherwise would keep the erased slice.
    fn erase(table: &TableName, key: &[u8], visibility: &Option<ScopeTagColumn>, surviving: Vec<Row>) -> Vec<Self> {
        let Some((place, id)) = rtdb_value::place::split_key(key) else { return Vec::new() };
        let change = |before, action| Self {
            series_ordinal: 0, removal: Default::default(), visibility: visibility.clone(), column_coordinates: Default::default(),
            change: RowChange { table: table.clone(), place: place.to_vec(), id: id.to_vec(), before, action },
        };
        let puts = surviving.iter().cloned().map(|row| change(Vec::new(), ChangeAction::Put(row))).collect::<Vec<_>>();
        std::iter::once(change(surviving, ChangeAction::Erased)).chain(puts).collect()
    }

    /// Takes the rows of `table` out of the changes that its commit made before it dropped the table. A put would show a row
    /// that is gone, and an image from before the drop is no image that a later event replaces. The marker of an erase stays,
    /// with the images that say who may be told of it.
    fn end_rows(feed: &mut Vec<Self>, table: &TableName) {
        feed.retain_mut(|event| {
            if event.change.table != *table { return true; }
            if matches!(event.change.action, ChangeAction::Delete) {
                event.change.before.clear();
                event.removal.masks_image = false;
            }
            !matches!(event.change.action, ChangeAction::Put(_))
        });
    }

    /// Whether this is an erase's marker that ends the feed of a label-scoped reader it cannot be shown to: the reader
    /// may hold the row. `ended` are the addresses the erase removed at this position and their labels. A place label is
    /// judged by the row's place instead.
    fn ends_feed(&self, scope: &ScopeFilter, ended: &ErasedAddresses, starts_empty: bool) -> bool {
        let (_, may_read) = ended.reads_row(&self.change.table, self.visibility.as_ref(), &self.change.place, scope);
        matches!(self.change.action, ChangeAction::Erased)
            && self.visibility.as_ref().is_some_and(|label| label.column != rtdb_typed::model::PLACE)
            && ended.of(&self.change.table).any(|(key, _)| rtdb_value::place::split_key(key)
                == Some((self.change.place.as_slice(), self.change.id.as_slice())))
            && erase_notice(ErasedRow { reads: false, may_read, named: true, starts_empty }) == EraseNotice::End
    }

    fn coordinates(&self, keys: &RowIidKey) -> impl Iterator<Item = (KeySelector, u32)> + '_ {
        std::iter::once((KeySelector::RowId, row_id_coordinate(keys, &self.change))).chain(
            self.column_coordinates.iter().map(|(column, hash)| (KeySelector::DeclaredColumn(column.clone()), *hash)),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn select(
        &self, selection: &Selection, valid: ValidSelect, scope: &ScopeFilter, erased: &BTreeSet<KeyId>,
        time: Timestamp, def: Option<&rtdb_typed::model::TableDef>, commit: (&Entry, u64), named: bool,
    ) -> Result<Option<Selected>> {
        let visibility = self.visibility.as_ref();
        let access = scope.for_table(visibility.is_some());
        let admitted = |row: &Row| self.admits(access, row);
        let (mut change, ended) = self.masked(erased, access == RowAccess::All, admitted);
        let visible = self.is_visible(&change, ended, scope, erased);
        change.before.retain(|row| admitted(row));
        if !named { change.action = ChangeAction::ErasedAddress; }
        let origin = if access == RowAccess::All && matches!(change.action, ChangeAction::Put(_)) {
            self.origin(commit, erased)
        } else {
            PutOrigin::Unstated
        };
        change.select_valid(selection, valid, visible, time.0, def, origin, Row::clone)
    }

    /// Whether the reader of `scope` hears of `change`, this change under the closed units. `ended` says whether it names a
    /// masked removal to a reader of an image that it ended.
    fn is_visible(&self, change: &RowChange<&Row>, ended: bool, scope: &ScopeFilter, erased: &BTreeSet<KeyId>) -> bool {
        let visibility = self.visibility.as_ref();
        let access = scope.for_table(visibility.is_some());
        let kind = match &change.action {
            ChangeAction::InstantSeries(edit) => return rtdb_typed::changes::admits_series_event(edit, scope, visibility),
            ChangeAction::Put(row) => return self.admits(access, row),
            ChangeAction::Delete | ChangeAction::Erased => memory_step::ChangeVisKind::DeleteOrErased,
            ChangeAction::Touched | ChangeAction::ErasedAddress => memory_step::ChangeVisKind::TouchedOrErasedAddress,
            // It names the table alone, and a reader whom the new declaration excludes must learn of it.
            ChangeAction::Schema => memory_step::ChangeVisKind::Schema,
        };
        memory_step::decide_change_visible(
            kind, access == RowAccess::All, self.hides_put(erased), ended,
            change.before.iter().any(|row| self.admits(access, row)), self.admits_place(access),
        )
    }

    fn admits(&self, access: RowAccess<'_>, row: &Row) -> bool {
        access.admits(self.visibility.as_ref().and_then(|label| row.scope_label(&label.column)))
    }

    /// Whether the label of the rows is their place, and the reader reads this one.
    fn admits_place(&self, access: RowAccess<'_>) -> bool {
        self.visibility.as_ref()
            .is_some_and(|label| label.column == rtdb_typed::model::PLACE && access.admits(Some(&self.change.place)))
    }

    /// Whether this is a put that an erase hides. It is told by the images that it ended alone, as a put of a label that the
    /// reader lacks. A selection that takes none of them hears nothing.
    fn hides_put(&self, erased: &BTreeSet<KeyId>) -> bool {
        self.removal.masked_put || puts_erased(&self.change.action, erased)
    }

    /// Whether an erase hides an image that this change ended.
    fn hides_image(&self, erased: &BTreeSet<KeyId>) -> bool {
        self.removal.masks_image || self.change.before.iter().any(|row| row_erased(row, erased))
    }

    fn row(&self) -> (&TableName, &[u8], &[u8]) {
        (&self.change.table, self.change.place.as_slice(), self.change.id.as_slice())
    }

    /// What made this put of the commit `at`. An erase puts a row again only beside its marker, and the row's newest version
    /// is then older than the commit. A commit that erases a row and also writes it does not say which made a put.
    fn origin(&self, (entry, at): (&Entry, u64), erased: &BTreeSet<KeyId>) -> PutOrigin {
        let first = entry.feed.partition_point(|event| event.row() < self.row());
        let mut own = entry.feed.iter().skip(first).take_while(|event| event.row() == self.row());
        let has_erased = own.any(|event| matches!(event.change.action, ChangeAction::Erased));
        let key = rtdb_value::place::row_key(&self.change.place, &self.change.id);
        let newest = entry.state.tables.get(&self.change.table)
            .and_then(|table| table.rows.get(&key)?.last())
            .map(|event| event.version.version);
        match memory_step::decide_put_origin(
            has_erased, self.removal.masks_image, self.change.before.iter().any(|row| row_erased(row, erased)), newest, at,
        ) {
            memory_step::PutOriginDecision::Written { masked } => PutOrigin::Written { masked },
            memory_step::PutOriginDecision::Again => PutOrigin::Again,
            memory_step::PutOriginDecision::Unstated => PutOrigin::Unstated,
        }
    }

    /// The change under the closed units, and whether it names a masked removal to a reader of an image it ended.
    /// A masked removal is an erase of its row to an unrestricted reader, who hears the row's name from the erase too, and to a
    /// reader of an image that it ended, who otherwise would hold the row as live. To any other scoped reader it is the plain
    /// delete over the images it reads, so that the event does not tell of a masked image. A masked put is the same to each
    /// of them as a delete that ended what the put replaced. The erase names the label of the masked image alone, so nothing
    /// later tells a reader of another label that the image he holds has ended.
    fn masked(
        &self, erased: &BTreeSet<KeyId>, unrestricted: bool, admitted: impl Fn(&Row) -> bool,
    ) -> (RowChange<&Row>, bool) {
        let mut change = self.change.as_ref();
        if let ChangeAction::InstantSeries(edit) = &mut change.action {
            rtdb_typed::changes::purge_series_event(edit, |unit| erased.contains(unit));
        }
        let masks_image = self.hides_image(erased);
        let masked_put = puts_erased(&self.change.action, erased);
        change.before.retain(|row| !row_erased(row, erased));
        if masked_put {
            Self::mask_put(&mut change, unrestricted);
        } else if matches!(change.action, ChangeAction::Delete) {
            let masks_delete = engine_step::masks_removal(self.removal.masked, self.removal.units.is_disjoint(erased));
            let ended = change.before.iter().any(|row| admitted(row));
            let action = memory_step::decide_masked_delete(masks_delete, masks_image, unrestricted, ended);
            return Self::mask_delete(change, action, ended);
        }
        (change, false)
    }

    fn mask_put(change: &mut RowChange<&Row>, unrestricted: bool) {
        match memory_step::decide_masked_put(unrestricted) {
            memory_step::MaskedPutAction::ErasedClearBefore => {
                change.action = ChangeAction::Erased;
                change.before.clear();
            }
            memory_step::MaskedPutAction::DeleteKeepBefore => change.action = ChangeAction::Delete,
        }
    }

    /// Shows a delete as `action` says. `ended` says whether its reader reads an image that it ended.
    fn mask_delete(mut change: RowChange<&Row>, action: memory_step::MaskedDeleteAction, ended: bool) -> (RowChange<&Row>, bool) {
        match action {
            memory_step::MaskedDeleteAction::Unchanged => return (change, false),
            memory_step::MaskedDeleteAction::PlainDelete => {}
            memory_step::MaskedDeleteAction::ErasedClearBefore => {
                change.action = ChangeAction::Erased;
                change.before.clear();
            }
        }
        (change, ended)
    }

    /// Drops what the closed units mask from the retained change and keeps how it is shown. A masked put stays as a delete that
    /// masks an image, which [`Self::masked`] shows in the same way.
    fn purge(&mut self, erased: &BTreeSet<KeyId>, series: &purge::SeriesInstants<'_>, cut: &purge::EndedHere<'_>) {
        if let ChangeAction::InstantSeries(edit) = &mut self.change.action {
            series.forget(edit, self.series_ordinal, cut);
            self.change.place.clone_from(&edit.place);
            self.change.id.clone_from(&edit.series_id);
            return;
        }
        self.removal.masks_image = self.hides_image(erased);
        self.change.before.retain(|row| !row_erased(row, erased));
        if puts_erased(&self.change.action, erased) {
            self.change.action = ChangeAction::Delete;
            self.removal.masks_image = true;
            self.removal.masked_put = true;
        } else if matches!(self.change.action, ChangeAction::Delete) && !self.removal.units.is_disjoint(erased) {
            self.removal.masked = true;
            self.removal.units.clear();
        }
    }
}

fn carries_any(units: &BTreeSet<Vec<u8>>, erased: &BTreeSet<KeyId>) -> bool {
    !erased.is_empty() && units.iter().any(|unit| erased.contains(&KeyId::of(unit)))
}

/// Whether a change puts a row that a closed unit hides.
fn puts_erased(action: &ChangeAction, erased: &BTreeSet<KeyId>) -> bool {
    matches!(action, ChangeAction::Put(row) if row_erased(row, erased))
}

/// Whether an edit of a series puts a sample that no erase took.
fn shows_sample(edit: &rtdb_typed::instant::Edit, erased: &BTreeSet<KeyId>) -> bool {
    matches!(&edit.op, rtdb_typed::instant::Op::Put(sample) if !sample.is_erased(|unit| erased.contains(unit)))
}

fn row_erased(row: &Row, erased: &BTreeSet<KeyId>) -> bool {
    carries_any(&row.units, erased)
}

impl Table {
    /// A stage over a zero vector never covers its table, because the build of the index stops at the row. This model gives no row
    /// an id of the store, so it cannot name the row as the reason.
    fn coverage(&self, identity: &[u8; 32], time: i64, erased: &BTreeSet<KeyId>) -> SectionCoverage {
        let stops = self.def.live_staged(time)
            .filter(|stage| staged_projections(&self.def.def, stage).any(|projection| projection.identity() == *identity))
            .any(|stage| self.rows.values().any(|events| self.row_versions(events, erased).iter()
                .any(|row| stage.index.undirected(|column| row.columns.get(column)))));
        let has_key = maintained_keys(&self.def, self.generation, time).any(|(.., key)| key.identity == *identity);
        let (held, missing) = memory_step::table_coverage_counts(!self.rows.is_empty(), stops, has_key);
        SectionCoverage { held, missing, owners: 1 }
    }

    fn visit_selected_events<'e>(&'e self, predicate: &Predicate, mut visit: impl FnMut(&'e EventList)) {
        if let Some(keys) = predicate.pinned_keys() {
            return keys.iter().filter_map(|key| self.rows.get(key)).for_each(visit);
        }
        if predicate.is_cleared() && let Some(posting) = predicate.row_filter().and_then(rtdb_typed::seek::sought_posting) {
            return self.posted_keys(&posting.entries()).into_iter()
                .filter(|key| rtdb_value::place::split_key(key).is_some_and(|(place, _)| predicate.admits_place(place)))
                .filter_map(|key| self.rows.get(&key)).for_each(visit);
        }
        let Some(places) = self.selected_places(predicate) else { return self.rows.values().for_each(visit) };
        for place in places {
            let range = rtdb_typed::seek::place_rows(place);
            for (_, events) in self.rows.range::<Vec<u8>, _>(&range.0..).take_while(|(key, _)| rtdb_value::index_key::KeySpan::of(&range).reaches(key)) {
                visit(events);
            }
        }
    }

    /// The keys of the rows that the `units` entries in `range` name.
    fn posted_keys(&self, range: &rtdb_value::index_key::KeyRange) -> BTreeSet<Vec<u8>> {
        self.unit_keys.range(range.0.clone()..).take_while(|entry| rtdb_value::index_key::KeySpan::of(range).reaches(entry))
            .filter_map(|entry| rtdb_typed::seek::unit_row(entry)).collect()
    }

    /// The places that `predicate` selects, or none where it takes every place.
    fn selected_places<'p>(&'p self, predicate: &'p Predicate) -> Option<BTreeSet<&'p [u8]>> {
        match predicate.named_places() {
            NamedPlaces::Every => None,
            NamedPlaces::Listed(places) => Some(places.all().iter().map(Vec::as_slice).collect()),
            NamedPlaces::Families { .. } | NamedPlaces::Members =>
                Some(self.places().filter(|place| predicate.admits_place(place)).collect()),
        }
    }

    fn selected_events(&self, predicate: &Predicate) -> Vec<&EventList> {
        let mut selected = Vec::new();
        self.visit_selected_events(predicate, |events| selected.push(events));
        selected
    }

    fn visit_visible_rows<'e>(&'e self, events: &'e EventList, hidden: impl Fn(&Event) -> bool, mut visit: impl FnMut(&'e Row)) {
        for (_, event) in visible_slices_of(events) {
            if !hidden(event) && let Some(row) = event.row() {
                visit(row);
            }
        }
    }

    /// The versions of one row a read over `valid` examines, newest first.
    fn window_versions<'e>(&self, events: &'e EventList, valid: ValidSelect) -> Vec<&'e Event> {
        if !self.def.def.valid_time() {
            if let Some(last) = events.last() && last.valid == ValidTime::ALWAYS {
                return vec![last];
            }
            let len = rtdb_typed::changes::visible_history_len(
                events.iter().rev().map(|event| event.valid),
                rtdb_typed::changes::HistoryWindow::of(valid), usize::MAX,
            );
            return events.iter().rev().take(len).collect();
        }
        let window = valid.section_window();
        events.window(window.from, window.to).collect()
    }

    fn visible<'e>(&self, events: &'e EventList, hidden: impl Fn(&Event) -> bool) -> impl Iterator<Item = (Cow<'e, Row>, &'e Event)> {
        visible_slices_of(events).filter_map(move |(valid, event)| {
            if hidden(event) { return None; }
            Some((event.stored_slice(&self.def, valid)?, event))
        })
    }

    /// Every slice of valid time the key still holds once the `erased` versions are gone.
    fn surviving(&self, events: &EventList, erased: impl Fn(&Event) -> bool) -> Vec<Row> {
        surviving_slices(events.iter().rev().map(|event| ErasedEdit {
            valid: event.valid, gone: false, masked: erased(event), put: matches!(event.operation, EventOperation::Put(_)), image: event,
        })).into_iter().filter_map(|(valid, event)| event.stored_slice(&self.def, valid).map(Cow::into_owned)).collect()
    }

    /// The versions port requires a contiguous slice. A single unmodified
    /// version already lives in one, even after unrelated schema changes.
    fn row_versions<'e>(&self, events: &'e EventList, erased: &BTreeSet<KeyId>) -> Cow<'e, [Row]> {
        let mut rows = self.visible(events, |event| event.erased(erased)).map(|(row, _)| row).peekable();
        match rows.next() {
            None => Cow::Borrowed(&[]),
            Some(Cow::Borrowed(row)) if rows.peek().is_none() => Cow::Borrowed(std::slice::from_ref(row)),
            Some(first) => Cow::Owned(std::iter::once(first).chain(rows).map(Cow::into_owned).collect()),
        }
    }

    /// Keep the full extent of intersecting slices for guard evidence and index retractions.
    fn overlapping<'e>(
        &self, events: &'e EventList, valid: ValidTime, erased: &BTreeSet<KeyId>,
    ) -> impl Iterator<Item = (Cow<'e, Row>, &'e Event)> {
        let (single, slices) = edited_slices(events, valid);
        single.into_iter().chain(slices).filter_map(move |(slice, event)| {
            if !slice.overlaps(&valid) || event.erased(erased) { return None; }
            Some((event.stored_slice(&self.def, slice)?, event))
        })
    }

    fn feed_before(&self, events: &EventList, valid: ValidTime, erased: &BTreeSet<KeyId>) -> (Vec<Row>, bool) {
        if let Some(last) = events.last() && last.valid == ValidTime::ALWAYS {
            if !engine_step::slice_nonempty(valid.from, valid.to) { return (Vec::new(), false); }
            return match last.sight(erased) {
                PriorSight::Readable => (
                    vec![last.stored_slice(&self.def, valid).expect("a readable predecessor is a put").into_owned()],
                    false,
                ),
                PriorSight::Masked => (Vec::new(), true),
                PriorSight::Gone => (Vec::new(), false),
            };
        }
        let (from, to) = span(valid);
        let edits = events.newest_first(usize::MAX, from, to).map(|(position, _)| {
            let event = &events[events.len() - 1 - position];
            (event.valid, event.prior_image(erased))
        });
        let before = change_before_images(edits, valid);
        (before.readable.into_iter().map(|(valid, event)| {
            event.stored_slice(&self.def, valid).expect("a readable predecessor is a put").into_owned()
        }).collect(), before.masked)
    }

    fn append(
        &mut self, key: Vec<u8>, event: Event, erased: &BTreeSet<KeyId>, stamp: (u64, i64), delta: &mut IndexDelta,
        changed: &mut TableChanges,
    ) {
        let existing = self.rows.get(&key);
        {
            let visible_previous: Vec<_> = existing.into_iter().flat_map(|history| self.overlapping(history, event.valid, erased)).collect();
            match self.count_action(&event, existing, erased) {
                CountAction::Skip => {}
                CountAction::DropAll => self.stats.mark_erased(),
                CountAction::Replace => count_versions(&mut self.stats, &self.def, &event, &visible_previous),
            }
            self.index_version(&event, &visible_previous, stamp, delta);
            record_images(changed, &event, visible_previous);
        }
        if let Some(row) = event.row() {
            let table = &self.def.def.table;
            let posting = rtdb_index::occupancy::posting(&row.place, event.version, event.at, event.valid.from,
                row.units.iter().map(|unit| KeyId::of(unit)));
            delta.entry(rtdb_index::occupancy::key(table.table_ref())).or_default().push(posting);
        }
        self.unit_keys.extend(event.posted().map(|digest| rtdb_typed::seek::posted_key(&digest, &key)));
        let is_new = existing.is_none();
        let mut events = existing.cloned().unwrap_or_default();
        if is_new { self.list_place(&key); }
        self.version_keys.insert(event.version, (key.clone(), events.len()));
        events.push(event);
        self.rows.insert(key, events);
    }

    /// What the statistics of the table do with `event`.
    fn count_action(&self, event: &Event, existing: Option<&EventList>, erased: &BTreeSet<KeyId>) -> CountAction {
        let counted = stats::TableStats::is_eligible(&self.def.def, &self.visibility) && !self.stats.sketches_dropped;
        engine_step::count_action(counted, counted && self.erase_reached(event, existing, erased))
    }

    /// Whether an erase reached `event` or a version of `existing`, the row that it is written to.
    fn erase_reached(&self, event: &Event, existing: Option<&EventList>, erased: &BTreeSet<KeyId>) -> bool {
        event.erased(erased) || existing.is_some_and(|history| history.purged
            || engine_step::asks_versions(!erased.is_empty(), !self.unit_keys.is_empty())
                && history.iter().any(|prior| prior.erased(erased)))
    }

    /// Adds to `delta` what `event` changes in the indexes of the table. `previous` are the slices that it can replace.
    fn index_version(&self, event: &Event, previous: &[(Cow<'_, Row>, &Event)], stamp: (u64, i64), delta: &mut IndexDelta) {
        if self.def.def.indexes.is_empty() && self.def.live_staged(stamp.1).next().is_none() { return; }
        let mut held = previous.iter().map(|(row, prior)| Asserted {
            remaining: vec![span(row.valid)], image: prior.image(&self.def).expect("an asserted image is a put"),
        }).collect();
        let targets = index_targets(&self.def, self.generation, stamp.1).collect::<Vec<_>>();
        let image = event.image(&self.def);
        derive_event(&mut held, span(event.valid), image, Some(stamp), &targets, delta);
    }

    /// Lists the place of a row that the table did not hold.
    fn list_place(&mut self, key: &[u8]) {
        if let Some((place, _)) = rtdb_value::place::split_key(key) {
            self.place_directory.entry(rtdb_typed::seek::places_key(place))
                .or_insert_with(|| place.to_vec());
        }
    }
}

/// Records the images that `event` ends and the one that it puts.
fn record_images(changed: &mut TableChanges, event: &Event, previous: Vec<(Cow<'_, Row>, &Event)>) {
    for (row, _) in previous {
        changed.overwrite(Version(event.at), row.into_owned(), event.valid);
    }
    changed.images.extend(event.row().cloned().map(|row| (Version(event.at), row)));
}

/// Counts the row that `event` puts in place of the `previous` ones.
fn count_versions(stats: &mut stats::TableStats, def: &Defined, event: &Event, previous: &[(Cow<'_, Row>, &Event)]) {
    for (old_row, _) in previous {
        stats.remove_row(&def.def, old_row);
    }
    if let Some(new_row) = event.read_row(def) {
        stats.insert_row(&def.def, &new_row);
    }
}

impl CarryBook {
    fn grouped_carries_at(
        &self, key: &SectionKey, prefix: &[u8], through: Timestamp, valid_until: Timestamp, width: usize,
    ) -> Result<(rtdb_index::section::WideSummary, Option<Timestamp>)> {
        let start = (key.clone(), prefix.to_vec(), Timestamp::MIN);
        let mut total = rtdb_index::section::WideSummary::zero(width);
        let mut next = None;
        for ((_, _, at), summary) in self.grouped.range(start..)
            .take_while(|((held, group, _), _)| held == key && group.starts_with(prefix))
            .filter(|((_, _, at), _)| *at <= through)
        {
            match memory_step::decide_carry_slot(at.0, valid_until.0) {
                memory_step::CarrySlotAction::Accumulate => total = total.add_expiry(summary)?,
                memory_step::CarrySlotAction::RecordNext => next = next.into_iter().chain([*at]).min(),
            }
        }
        Ok((total, next))
    }

    fn admit_group(&mut self, section: SectionKey, group: &KeptGroup, time: Timestamp) -> Result<()> {
        let added = rtdb_index::section::Summary { rows: 1, length: 0, sums: group.sums().to_vec() }.widen();
        let held = self.grouped.entry((section, group.key().to_vec(), time))
            .or_insert_with(|| rtdb_index::section::WideSummary::zero(group.sums().len()));
        *held = held.add_expiry(&added)?;
        Ok(())
    }

    fn admit(
        &mut self, section: SectionKey, place: &[u8], version: VersionId, group: Option<&KeptGroup>, time: Timestamp,
    ) -> Result<bool> {
        let digest = Sha256::new_with_prefix(b"rtdb.memory/kept-event/v1\0").chain_update(version.iid)
            .chain_update(version.system_from.to_be_bytes()).chain_update(version.version.to_be_bytes()).chain_update(version.ordinal.to_be_bytes()).finalize().into();
        let event = (section.clone(), place.to_vec(), digest);
        if self.settled.contains_key(&event) { return Ok(false); }
        if let Some(group) = group {
            self.admit_group(section, group, time)?;
        } else {
            let held = self.kept_counts.entry((section, place.to_vec(), time)).or_default();
            *held = rtdb_index::total::add_kept(*held, 1)?;
        }
        self.settled.insert(event, time);
        Ok(true)
    }

    /// Keeps the carries of the places `filter` selects whole ([`ForkScopeFilter::admits_summary`]).
    fn inherit(&mut self, filter: &ForkScopeFilter) -> Result<()> {
        let mut counts = BTreeMap::new();
        for (key, count) in &self.kept_counts {
            if filter.admits_summary(&key.0.table, &key.1)? { counts.insert(key.clone(), *count); }
        }
        let mut grouped = BTreeMap::new();
        for (key, summary) in &self.grouped {
            let (place, _) = rtdb_value::index_key::split_ordered_place_cow(&key.1).ok_or_else(|| Anomaly::from_code(
                rtdb_index::errors::CORRUPT_SECTION, "A grouped carry names no place"))?;
            if filter.admits_summary(&key.0.table, &place)? { grouped.insert(key.clone(), summary.clone()); }
        }
        // Every settled event has its count or its group among the carries above, which already refused a split place.
        self.settled.retain(|(section, place, _), _| filter.admits_summary(&section.table, place).unwrap_or(false));
        self.kept_counts = counts;
        self.grouped = grouped;
        Ok(())
    }

    fn cap(&mut self, through: Timestamp) {
        self.kept_counts.retain(|(_, _, at), _| *at <= through);
        self.grouped.retain(|(_, _, at), _| *at <= through);
        self.settled.retain(|_, at| *at <= through);
    }

    /// Drops the carries of `tables`.
    fn forget(&mut self, tables: &BTreeSet<rtdb_value::id::TableRef>) {
        self.kept_counts.retain(|(section, _, _), _| !tables.contains(&section.table));
        self.grouped.retain(|(section, _, _), _| !tables.contains(&section.table));
        self.settled.retain(|(section, _, _), _| !tables.contains(&section.table));
    }

    /// Takes the carries of `tables` from `head` in place of its own.
    fn replace_from(&mut self, head: &Self, tables: &BTreeSet<rtdb_value::id::TableRef>) {
        self.forget(tables);
        self.kept_counts.extend(head.kept_counts.iter().filter(|((section, _, _), _)| tables.contains(&section.table))
            .map(|(key, count)| (key.clone(), *count)));
        self.grouped.extend(head.grouped.iter().filter(|((section, _, _), _)| tables.contains(&section.table))
            .map(|(key, summary)| (key.clone(), summary.clone())));
        self.settled.extend(head.settled.iter().filter(|((section, _, _), _)| tables.contains(&section.table))
            .map(|(event, at)| (event.clone(), *at)));
    }
}

mod state;

fn version_at(version: VersionId) -> rtdb_typed::submit::VersionAt {
    rtdb_typed::submit::VersionAt { system_from: Timestamp(version.system_from), version: version.version, ordinal: version.ordinal }
}

mod predecessor;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod predecessor_step;
use predecessor::PredecessorView;

#[cfg(test)]
mod tests;
