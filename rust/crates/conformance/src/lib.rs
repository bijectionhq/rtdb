//! Portable data and a shared executor for the typed engine contract.
//!
//! Each vector requires an isolated table namespace and a runner starting on its parent database.

#![forbid(unsafe_code)]

#[cfg(feature = "adapter")]
pub mod adapter;
mod memory;
mod refusal;
mod vectors;

use std::{collections::{BTreeMap, BTreeSet}, future::Future, num::NonZeroUsize};

use rtdb_index::lifecycle::SectionCoverage;
use rtdb_typed::{
    changes::ChangeAction,
    erase::binding::{self, BindingIntent, BindingRef, BoundUnit, MemberSubjectPosition, SubjectHit, SubjectPage},
    filter::Predicate,
    generation_floor::GenerationLease,
    interest::Selection,
    model::{Row, TableDef, TableName, Value},
    query::{Group, Query},
    read::Described,
    submit::{Alternative, BoundGroup, Branch, DeadlineMinimumArm, EraseUnits, GlobalRef, Guard, HistoryWindow, Instant, Mutation, PutRow, Refusal, RowDeadlineAddress, RowDeadlineEdited, global_changes},
};
use rtdb_value::{coord::{DatabaseId, Version}, timestamp::Timestamp, key_id::GenerationUnit};

pub use memory::{Memory, Reopen, standalone_exclusion};
pub use refusal::{RefusalKind, refusal_catalogue};
pub use vectors::vectors;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub type Mark = &'static str;

/// Signed statements of how a database ended, with their payloads and the key that signs them, as JSON. A verifier that is
/// written in another language checks its bytes against them.
pub const DATABASE_END_VECTORS: &str = include_str!("../../adapter-api/testdata/database-end-v1.json");

/// Cases that require a hosted fixture alongside the portable vector corpus.
#[derive(Clone, Copy, Debug)]
pub enum HostedCase {
    OwnerCounter,
    ReadRequestBytes,
    ByteBudgetedSelectors,
    /// Owner, lineage and placement scope of hosted dues; the embedded engine has no placement to address.
    DueScope,
    /// An erased put on a page with event positions; the embedded engine names the row there.
    ErasedAddress,
    /// Work reports of reads and their refusals, requested per call at the transport.
    RefusalQueryWork,
    /// Decision work reported on a refused Submit, requested per call at the transport.
    RefusalSubmitWork,
    /// The Submit append envelope funds answer recipes from the shared read envelope.
    AnswerRecipeBudget,
    OrderedUnitBindingProposals,
    UnitBindingLineage,
    UnitBindingAdoption,
    FamilySubjectHits,
    /// Cross-pool family reads and descendant binding probes relayed through cell ingress.
    FamilyMemberRelay,
    /// Remote costed join-order planning, disclosure precedence, history staleness, and receive budget.
    PlanJoinOrder,
    /// A read whose caller presents no witness; the embedded engine takes it as a read option.
    UnwitnessedRead,
}

impl HostedCase {
    pub const ALL: [Self; 15] = [
        Self::OwnerCounter, Self::ReadRequestBytes, Self::ByteBudgetedSelectors, Self::DueScope, Self::ErasedAddress,
        Self::RefusalQueryWork, Self::RefusalSubmitWork, Self::AnswerRecipeBudget,
        Self::OrderedUnitBindingProposals, Self::UnitBindingLineage, Self::UnitBindingAdoption,
        Self::FamilySubjectHits, Self::FamilyMemberRelay, Self::PlanJoinOrder,
        Self::UnwitnessedRead,
    ];

    pub const fn requires_family(&self) -> bool {
        matches!(self, Self::OrderedUnitBindingProposals | Self::UnitBindingLineage | Self::UnitBindingAdoption
            | Self::FamilySubjectHits | Self::FamilyMemberRelay)
    }

    pub const fn features(self) -> &'static [&'static str] {
        match self {
            Self::OwnerCounter => &[rtdb_typed::owner_counter::FEATURE],
            Self::ReadRequestBytes => &["typed.read-request-bytes"],
            Self::ByteBudgetedSelectors => &["typed.byte-budgeted-selectors"],
            Self::DueScope => &["typed.pending-dues-scope", "typed.row-due-owner-lineage"],
            Self::ErasedAddress => &["typed.change-erased-address"],
            Self::RefusalQueryWork => &["typed.refusal-query-work", "typed.query-work-plan"],
            Self::RefusalSubmitWork => &["typed.refusal-submit-work"],
            Self::AnswerRecipeBudget => &["typed.shared-answer-recipe-budget"],
            Self::OrderedUnitBindingProposals => &["typed.ordered-unit-binding-proposals"],
            Self::UnitBindingLineage => &["typed.unit-binding-lineage"],
            Self::UnitBindingAdoption => &["typed.unit-binding-adoption"],
            Self::FamilySubjectHits => &["typed.family-subject-hits"],
            Self::FamilyMemberRelay => &["typed.family-member-relay"],
            Self::PlanJoinOrder => &[rtdb_typed::planning::PLAN_JOIN_ORDER_FEATURE],
            Self::UnwitnessedRead => &[rtdb_typed::read::UNWITNESSED_READ_FEATURE],
        }
    }
}

#[derive(Clone, Debug)]
pub struct Vector {
    pub name: &'static str,
    pub features: &'static [&'static str],
    pub setup: Vec<Batch>,
    pub operation: Vec<Check>,
}

/// A batch's assigned time is deterministic in memory.
/// A hosted writer assigns its own time and judges any request window against that time.
#[derive(Clone, Debug)]
pub struct Batch {
    pub at: Timestamp,
    pub retry: u8,
    pub ops: Vec<Mutation>,
    pub guards: Vec<Guard>,
    pub alternative: Option<Alternative>,
    pub within: Option<HistoryWindow>,
    pub generation_lease: Option<Lease>,
}

/// The ordered generation publication offered as attempt evidence by a vector.
#[derive(Clone, Debug)]
pub struct Lease {
    position: u64,
    before: Timestamp,
    units: Vec<GenerationUnit>,
}

impl Batch {
    fn generation_lease(&self, database: [u8; 16]) -> Option<GenerationLease> {
        self.generation_lease.as_ref().map(|lease| {
            GenerationLease::new(database, lease.position, lease.before, lease.units.iter().copied())
                .expect("a canonical generation publication")
        })
    }

    /// The conformance actor's single lineage, named exactly when the batch carries a fence write.
    pub fn fence_lineage(&self) -> Option<rtdb_typed::fence::FenceLineageName> {
        self.ops.iter().chain(self.alternative.iter().flat_map(|arm| &arm.on_false)).any(|op| matches!(op, Mutation::Fence(_)))
            .then(|| rtdb_typed::fence::FenceLineageName::new("conformance").expect("a canonical lineage name"))
    }
}

#[derive(Clone, Debug)]
pub struct Check {
    pub operation: Operation,
    pub expected: Expected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Database {
    Parent,
    Fork,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum BoundIntentSpec {
    Propose(Mark),
    Attach { unit: Mark, descendant: Database },
    Adopt { unit: Mark, descendant: Database },
}

#[derive(Clone, Debug)]
pub enum Operation {
    Evolution {
        current: TableDef,
        proposed: TableDef,
    },
    Submit(Batch),
    SubmitWithLease {
        batch: Batch,
        issued_at: Mark,
        before: Timestamp,
        units: Vec<GenerationUnit>,
    },
    Read {
        database: Database,
        at: Option<Mark>,
        query: Query,
    },
    AnswerGuard {
        query: Query,
        intervening: Batch,
        check: Batch,
    },
    GlobalGuards {
        check: Batch,
        generations: Vec<(GlobalRef, Mark)>,
    },
    GlobalGenerations {
        at: Mark,
        records: Vec<GlobalRef>,
    },
    GlobalChanges {
        keys: BTreeSet<Vec<u8>>,
        resume: Option<Mark>,
        save: Mark,
    },
    PinFeed { pin: u64, after: Mark, until: Timestamp },
    /// Terminally seal the parent. A shared hosted fixture cannot, so the hosted run skips these vectors.
    Seal,
    SealedIndexedChanges { after: Mark, selection: Selection },
    WakeupLayout { wakeup: uuid::Uuid },
    /// Fired wakes of one keyed enrollment through a witnessed time; a single due is saved under `save`.
    WakeupDues { table: TableName, wakeup: uuid::Uuid, through: Timestamp, save: Option<Mark> },
    WakeupDebt { table: TableName, wakeup: uuid::Uuid, place: Vec<u8> },
    WakeupLane { table: TableName, firing: Mark, save: Mark },
    /// Advance the saved lane past the saved firing through a whole commit.
    SettleWakeup { batch: Batch, firing: Mark, lane: Mark, through: Mark },
    /// Enroll a retained change cursor; it holds the floor until acknowledged past or lapsed.
    EnrollCursor { pin: u64, at: Mark },
    PinnedChanges { pin: u64, after: Mark, through: Mark, selection: Selection },
    ReleaseFeedPin { pin: u64 },
    /// One census page read under a live feed pin, from the head or a saved continuation.
    HeldCensus {
        pin: u64,
        table: TableName,
        resume: Option<Mark>,
        limit: NonZeroUsize,
        witness: Mark,
        continuation: Mark,
    },
    PlaceCensus {
        at: Mark,
        table: TableName,
        witness: Mark,
    },
    EmptyRange {
        table: TableName,
        place: Vec<u8>,
        index: &'static str,
        lower: Vec<u8>,
        upper: Vec<u8>,
        after: Mark,
        witness: Option<Mark>,
    },
    WitnessedRead { query: Query, save: Mark },
    /// Read at the head and hold the committed answer for a later interest.
    RecordedRead { query: Query, save: Mark },
    InterestEvents { after: Mark, through: Mark, target: InterestTarget },
    WitnessGuard {
        check: Batch,
        witness: Mark,
    },
    /// Redeem after `after`, the last contributor an earlier page delivered, or from the first.
    CountContributors { query: Query, at: Mark, columns: BTreeSet<String>, after: Option<rtdb_typed::count_contributors::Position> },
    Changes {
        after: Mark,
        through: Mark,
        selection: Selection,
    },
    Dues {
        table: TableName,
        place: Vec<u8>,
        through: Timestamp,
    },
    AwaitCoverage {
        query: Query,
        until: Timestamp,
    },
    WaitUntil(Timestamp),
    Fork {
        at: Mark,
    },
    MintBoundUnit {
        place: Vec<u8>,
        subject: [u8; 32],
        mint_ms: u64,
        tag: [u8; 10],
        save: Mark,
    },
    SubmitBound {
        database: Database,
        batch: Batch,
        table: TableName,
        row: PutRow,
        place: Vec<u8>,
        subject: [u8; 32],
        intent: BoundIntentSpec,
    },
    EraseBoundUnit {
        database: Database,
        batch: Batch,
        unit: Mark,
        permit: [u8; 32],
    },
    DeleteAttachment {
        database: Database,
        batch: Batch,
        place: Vec<u8>,
        unit: Mark,
    },
    FamilySubjectPage {
        database: Database,
        routes: Predicate,
        subject: [u8; 32],
        ceiling: Option<Mark>,
        limit: u32,
        resume: Option<Mark>,
        save: Option<Mark>,
    },
    RaiseFloor {
        through: Mark,
    },
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Receipt {
    pub position: u64,
    pub digest: [u8; 32],
    pub adds: Vec<i64>,
    pub time: Option<Timestamp>,
    pub deadlines: Vec<RowDeadlineEdited>,
    pub branch: Branch,
    pub fit_denials: Vec<BoundGroup>,
}

#[derive(Clone, Debug)]
pub struct ExpectedDeadline {
    pub mutation_ordinal: u32,
    pub address: RowDeadlineAddress,
    pub when: Instant,
    pub minimum_arm: Option<DeadlineMinimumArm>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Applied(Receipt),
    Validated,
    Refused(Refusal),
    /// The refusal of a runner that hears only what stands at the refused places, and not which judgement refused them.
    Conflicted(Conflict),
}

/// What the adapter tells of a refusal that has no reason of its own on the wire.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Conflict {
    pub site: Option<rtdb_typed::submit::SubmitSite>,
    pub mutation: usize,
    pub places: Vec<usize>,
    /// The erasure unit at the place. `None` if nothing usable stands there.
    pub unit: Option<Vec<u8>>,
}

impl Conflict {
    /// What the adapter tells of `refusal`. `None` if the wire has a reason for it.
    pub fn of(refusal: &Refusal) -> Option<Self> {
        let (site, cause) = refusal.site_and_cause();
        let (mutation, places, unit) = match cause {
            Refusal::BindingClosed { mutation, binding_ref_index, .. } => (*mutation, vec![*binding_ref_index], None),
            Refusal::BindingConflict { mutation, current, binding_ref_index, .. } => {
                (*mutation, vec![*binding_ref_index], Some(current.bytes()))
            }
            Refusal::HoldUnfound { mutation, places } => (*mutation, places.iter().map(|place| *place as usize).collect(), None),
            _ => return None,
        };
        Some(Self { site, mutation, places, unit })
    }
}

impl Decision {
    /// Whether this is `expected`, as far as the runner hears it.
    pub fn refuses(&self, expected: &Refusal) -> bool {
        match self {
            Self::Refused(cause) => cause == expected,
            Self::Conflicted(conflict) => Some(conflict) == Conflict::of(expected).as_ref(),
            Self::Applied(_) | Self::Validated => false,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadAnswer {
    Rows(Vec<Row>),
    Ranked(Vec<Row>),
    Nearest(Vec<Row>),
    Fused(Vec<Row>),
    Count(u64),
    Groups(Vec<Group>),
    Total { count: u64, sums: Vec<i128> },
    Described(Described),
    InvalidQuery,
    UnknownTable,
    EmptyRange { first_occupied: Option<Version> },
    FirstExpiry(rtdb_typed::query::FirstExpiry),
}

pub struct Read {
    pub position: u64,
    pub answer: ReadAnswer,
    pub witness: Option<Vec<u8>>,
    pub recorded_answer: Option<rtdb_typed::recorded_answer::AnswerObservation>,
    pub count_contributors: Option<rtdb_typed::count_contributors::Page>,
}

pub struct CensusPage {
    pub position: u64,
    pub places: Vec<Vec<u8>>,
    pub next: rtdb_typed::place_census::Next,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub matched: Option<u32>,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub before: Vec<Row>,
    pub action: ChangeAction,
}

/// A fired keyed interest wake: its lane address and the exact pending event.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WakeupDue {
    pub row_key: Vec<u8>,
    pub event: uuid::Uuid,
}

/// The current lane of a pending firing, its key selector and hash range.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct WakeupLane {
    pub key: rtdb_typed::changes::KeySelector,
    pub guard: rtdb_typed::changes::lanes::LaneGuard,
    pub range: (u32, u64),
}

/// The armed and fired wakes of one enrollment at one place.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct WakeupDebt {
    pub armed: u64,
    pub fired: u64,
    pub earliest_armed_at_micros: Option<i64>,
}

/// One complete page of an indexed window over a terminally sealed database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SealedWindow {
    pub keys: Vec<(Vec<u8>, Vec<u8>)>,
    /// The first cut whose admitted membership differs, which ends the window.
    pub registry_changed_at: Option<u64>,
}

/// What a live interest follows: a selection, or a committed read's held answer.
#[derive(Clone, Debug)]
pub enum InterestTarget {
    Selection(Selection),
    HeldAnswer(Mark),
    HeldAnswerWithRecipe(Mark),
}

/// A live interest redeemed against the runner's database.
#[derive(Clone, Debug)]
pub enum Interest {
    Selection(Selection),
    HeldAnswer { sealed: Vec<u8>, recipe: Option<Vec<u8>> },
}

/// Positioned events of one interest after a cursor, with its range completeness and any invalidation.
#[derive(Clone, Debug, Default)]
pub struct InterestEvents {
    pub events: Vec<(u64, Change)>,
    /// The inclusive version delivered for each named range, keyed by its start.
    pub ranges: BTreeMap<Vec<u8>, u64>,
    pub invalidated: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum EventKind {
    InstantSeries,
    Put,
    Touched,
    Delete,
    Erased,
    ErasedAddress,
    Schema,
}

impl EventKind {
    fn of(action: &ChangeAction) -> Self {
        match action {
            ChangeAction::Put(_) => Self::Put,
            ChangeAction::Touched => Self::Touched,
            ChangeAction::Delete => Self::Delete,
            ChangeAction::Erased => Self::Erased,
            ChangeAction::ErasedAddress => Self::ErasedAddress,
            ChangeAction::InstantSeries(_) => Self::InstantSeries,
            ChangeAction::Schema => Self::Schema,
        }
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Due {
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub role: String,
}

#[derive(Clone, Debug)]
pub enum Coverage {
    Observed,
    GrowsFrom(Mark),
}

#[derive(Clone, Debug)]
pub enum Expected {
    Evolution(Option<TableDef>),
    Applied {
        mark: Mark,
        adds: Vec<i64>,
    },
    SelectedArm { mark: Mark, branch: Branch, fit_denials: Vec<BoundGroup> },
    Armed { mark: Mark, deadlines: Vec<ExpectedDeadline> },
    Replay(Mark),
    Validated,
    Refused(Refusal),
    IndexBuilding {
        mutation: usize,
    },
    FutureBasis {
        guard: usize,
        at_least: Mark,
    },
    Read(ReadAnswer),
    CountContributors { count: u64, rows: Vec<rtdb_typed::model::Row> },
    /// The live samples of one instant series, each by its instant and value.
    Samples(Vec<(i64, Vec<u8>)>),
    Rows {
        cells: Vec<(Vec<u8>, Vec<u8>, BTreeMap<String, Value>)>,
    },
    Described {
        def: TableDef,
        added: BTreeMap<String, Mark>,
        stage: Option<Stage>,
    },
    Changes(Vec<(Vec<u8>, Vec<u8>)>),
    ChangeImages(Vec<Change>),
    InterestEvents {
        events: Vec<(Mark, Vec<u8>, Vec<u8>, EventKind)>,
        ranges: Vec<(Vec<u8>, Mark)>,
        invalidated: Option<Mark>,
    },
    GlobalGenerations(Vec<Option<Mark>>),
    GlobalChanges { through: Mark, edits: Vec<(Vec<u8>, Mark)> },
    CensusPages(Vec<Vec<Vec<u8>>>),
    HeldCensusPage { places: Vec<Vec<u8>>, more: bool },
    SealedIndexed { keys: Vec<(Vec<u8>, Vec<u8>)>, registry_changed_at: Option<Mark> },
    WakeupLayout { generation: Mark, count: rtdb_typed::changes::lanes::LaneCount },
    WakeupDues { places: Vec<Vec<u8>>, generation: Mark, count: rtdb_typed::changes::lanes::LaneCount },
    WakeupDebt { armed: u64, fired: u64, earliest: bool },
    WakeupLane { key: rtdb_typed::changes::KeySelector, generation: Mark, revised: Mark, count: rtdb_typed::changes::lanes::LaneCount },
    FirstOccupied(Option<Mark>),
    Dues(Vec<Due>),
    FloorPinnedAt(Mark),
    /// The raised floor stops at or below the mark, as a shared database may hold older cuts too.
    FloorAtMost(Mark),
    BindingConflict {
        mutation: usize,
        current: Mark,
        binding_ref_index: usize,
        place: Vec<u8>,
        subject: [u8; 32],
        proposed: Mark,
    },
    BindingClosed {
        mutation: usize,
        binding_ref_index: usize,
        place: Vec<u8>,
        subject: [u8; 32],
        proposed: Mark,
    },
    SubjectHits {
        hits: Vec<(Database, Mark, Vec<u8>)>,
        more: bool,
    },
    Done,
}

#[derive(Clone, Debug)]
pub struct Stage {
    pub remember: Mark,
    pub name: &'static str,
    pub owner: Vec<u8>,
    pub expires_at: Timestamp,
    pub coverage: Coverage,
}

/// A passive port implemented by the engine, adapter and downstream conformance clients.
pub trait Runner {
    fn submit(&mut self, batch: &Batch) -> impl Future<Output = Result<Decision>>;
    fn submit_on(&mut self, database: Database, batch: &Batch) -> impl Future<Output = Result<Decision>>;
    fn database_id(&self, database: Database) -> Result<DatabaseId>;
    fn binding_cell(&self, place: &[u8], subject: &[u8; 32]) -> Result<u64>;
    fn family_subject_member_page(
        &mut self,
        database: Database,
        routes: &Predicate,
        subject: [u8; 32],
        ceiling: Option<u64>,
        limit: u32,
        position: Option<MemberSubjectPosition>,
    ) -> impl Future<Output = Result<SubjectPage>>;
    fn read(
        &mut self,
        database: Database,
        at: Option<u64>,
        query: &Query,
    ) -> impl Future<Output = Result<Read>>;
    fn changes(
        &mut self,
        after: u64,
        through: u64,
        selection: &Selection,
    ) -> impl Future<Output = Result<Vec<Change>>>;
    fn interest_events(
        &mut self,
        after: u64,
        through: u64,
        interest: &Interest,
    ) -> impl Future<Output = Result<InterestEvents>>;
    fn global_generations(
        &mut self,
        at: u64,
        records: &[GlobalRef],
    ) -> impl Future<Output = Result<Vec<(GlobalRef, Option<Version>)>>>;
    fn global_changes(
        &mut self, keys: &BTreeSet<Vec<u8>>, resume: Option<global_changes::Cursor>,
    ) -> impl Future<Output = Result<global_changes::Page>>;
    fn place_census(
        &mut self,
        table: &TableName,
        start: rtdb_typed::place_census::Start,
        limit: NonZeroUsize,
        hold: Option<u64>,
    ) -> impl Future<Output = Result<CensusPage>>;
    fn pin_feed(&mut self, pin: u64, after: u64, until: Timestamp) -> impl Future<Output = Result<()>>;
    fn enroll_cursor(&mut self, pin: u64, after: u64) -> impl Future<Output = Result<()>>;
    fn seal(&mut self) -> impl Future<Output = Result<()>>;
    fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> impl Future<Output = Result<SealedWindow>>;
    fn wakeup_layout(
        &mut self, wakeup: uuid::Uuid,
    ) -> impl Future<Output = Result<(Version, rtdb_typed::changes::lanes::LaneCount)>>;
    fn wakeup_dues(
        &mut self, table: &TableName, wakeup: uuid::Uuid, through: Timestamp,
    ) -> impl Future<Output = Result<Vec<WakeupDue>>>;
    fn wakeup_debt(
        &mut self, table: &TableName, wakeup: uuid::Uuid, place: &[u8],
    ) -> impl Future<Output = Result<WakeupDebt>>;
    fn wakeup_lane(&mut self, table: &TableName, due: &WakeupDue) -> impl Future<Output = Result<WakeupLane>>;
    fn pinned_changes(
        &mut self, pin: u64, after: u64, through: u64, selection: &Selection,
    ) -> impl Future<Output = Result<Vec<Change>>>;
    fn release_feed_pin(&mut self, pin: u64) -> impl Future<Output = Result<()>>;
    fn dues(
        &mut self,
        table: &TableName,
        place: &[u8],
        through: Timestamp,
    ) -> impl Future<Output = Result<Vec<Due>>>;
    fn await_coverage(
        &mut self,
        query: &Query,
        until: Timestamp,
    ) -> impl Future<Output = Result<()>>;
    fn wait_until(&mut self, time: Timestamp) -> impl Future<Output = Result<()>>;
    fn fork(&mut self, at: u64) -> impl Future<Output = Result<()>>;
    fn raise_floor(&mut self, through: u64) -> impl Future<Output = Result<rtdb_history::history_pin::RaisedFloor<u64>>>;
}

#[derive(Default)]
struct Observations {
    receipts: BTreeMap<Mark, Receipt>,
    stages: BTreeMap<Mark, ([u8; 32], SectionCoverage)>,
    witnesses: BTreeMap<Mark, Vec<u8>>,
    global_cursors: BTreeMap<Mark, global_changes::Cursor>,
    answers: BTreeMap<Mark, rtdb_typed::recorded_answer::AnswerObservation>,
    continuations: BTreeMap<Mark, Vec<u8>>,
    firings: BTreeMap<Mark, WakeupDue>,
    lanes: BTreeMap<Mark, rtdb_typed::changes::lanes::LaneGuard>,
    bound_units: BTreeMap<Mark, BoundUnit>,
    subject_pages: BTreeMap<Mark, (u64, Option<MemberSubjectPosition>)>,
}

impl Observations {
    fn position(&self, mark: Mark) -> u64 {
        self.receipts[mark].position
    }

    fn decision(&mut self, result: Decision, expected: &Expected) {
        match (result, expected) {
            (Decision::Applied(receipt), Expected::Applied { mark, adds }) => {
                assert_ne!(receipt.digest, [0; 32]);
                assert_eq!(&receipt.adds, adds);
                assert!(self.receipts.insert(*mark, receipt).is_none());
            }
            (Decision::Applied(receipt), Expected::SelectedArm { mark, branch, fit_denials }) => {
                assert_ne!(receipt.digest, [0; 32]);
                assert_eq!(&receipt.branch, branch);
                assert_eq!(&receipt.fit_denials, fit_denials);
                assert!(self.receipts.insert(*mark, receipt).is_none());
            }
            (Decision::Applied(receipt), Expected::Armed { mark, deadlines }) => {
                assert_ne!(receipt.digest, [0; 32]);
                assert!(receipt.adds.is_empty());
                let time = receipt.time.expect("an ordered arming has an assigned time");
                assert_eq!(receipt.deadlines.len(), deadlines.len());
                let mut events = BTreeSet::new();
                for (edit, expected) in receipt.deadlines.iter().zip(deadlines) {
                    assert_eq!(edit.mutation_ordinal, expected.mutation_ordinal);
                    assert_eq!(edit.address, expected.address);
                    assert_eq!(edit.minimum_arm, expected.minimum_arm);
                    let armed = edit.armed.expect("expected an armed deadline");
                    let when = match expected.when {
                        Instant::At(at) => at,
                        Instant::CommitTime { plus_micros } => time.0.saturating_add(plus_micros),
                    };
                    assert_eq!(armed.at_micros, when);
                    assert!(!armed.event_id.is_nil());
                    assert!(events.insert(armed.event_id));
                }
                assert!(self.receipts.insert(*mark, receipt).is_none());
            }
            (Decision::Applied(receipt), Expected::Replay(mark)) => {
                assert_eq!(receipt, self.receipts[mark]);
            }
            (Decision::Validated, Expected::Validated) => {}
            (
                Decision::Refused(Refusal::AssertFailed { guard, competitor }),
                Expected::Refused(Refusal::AssertFailed {
                    guard: expected_guard,
                    competitor: expected_competitor,
                }),
            ) => {
                assert_eq!(guard, *expected_guard);
                if let Some(expected) = expected_competitor {
                    assert_eq!(competitor, Some(*expected));
                } else {
                    assert!(competitor.is_some());
                }
            }
            // The adapter tells a moved generation as the failed guard that names it, without a competitor.
            (
                Decision::Refused(Refusal::AssertFailed { guard, competitor: None }),
                Expected::Refused(Refusal::GlobalChangedAt { guard: expected }),
            ) => assert_eq!(guard, *expected),
            (result @ (Decision::Refused(_) | Decision::Conflicted(_)), Expected::Refused(expected)) => {
                assert!(result.refuses(expected), "expected {expected:?}, received {result:?}");
            }
            (
                result @ (Decision::Refused(_) | Decision::Conflicted(_)),
                Expected::BindingConflict {
                    mutation,
                    current,
                    binding_ref_index,
                    place,
                    subject,
                    proposed,
                },
            ) => {
                let expected = Refusal::BindingConflict {
                    mutation: *mutation,
                    current: self.bound_units[current],
                    binding_ref_index: *binding_ref_index,
                    binding_ref: BindingRef {
                        place: place.clone(),
                        subject: *subject,
                        intent: BindingIntent::Propose(self.bound_units[proposed]),
                    },
                };
                assert!(result.refuses(&expected), "expected {expected:?}, received {result:?}");
            }
            (
                result @ (Decision::Refused(_) | Decision::Conflicted(_)),
                Expected::BindingClosed {
                    mutation,
                    binding_ref_index,
                    place,
                    subject,
                    proposed,
                },
            ) => {
                let expected = Refusal::BindingClosed {
                    mutation: *mutation,
                    binding_ref_index: *binding_ref_index,
                    binding_ref: BindingRef {
                        place: place.clone(),
                        subject: *subject,
                        intent: BindingIntent::Propose(self.bound_units[proposed]),
                    },
                };
                assert!(result.refuses(&expected), "expected {expected:?}, received {result:?}");
            }
            (
                Decision::Refused(Refusal::IndexBuilding { mutation, coverage }),
                Expected::IndexBuilding { mutation: expected },
            ) => {
                assert_eq!(&mutation, expected);
                assert!(coverage.owners > 0);
                assert!(coverage.missing > 0);
                self.stages.insert("uncovered", ([0; 32], coverage));
            }
            (
                Decision::Refused(Refusal::BasisAfterPredecessor { guard, predecessor }),
                Expected::FutureBasis {
                    guard: expected,
                    at_least,
                },
            ) => {
                assert_eq!(&guard, expected);
                assert!(predecessor.0 >= self.position(at_least));
            }
            (result, expected) => panic!("expected {expected:?}, received {result:?}"),
        }
    }

    fn answer(&mut self, answer: ReadAnswer, expected: &Expected) {
        match (answer, expected) {
            (result, Expected::Read(expected)) => assert_eq!(&result, expected),
            (
                ReadAnswer::Rows(rows)
                | ReadAnswer::Ranked(rows)
                | ReadAnswer::Nearest(rows)
                | ReadAnswer::Fused(rows),
                Expected::Rows { cells },
            ) => {
                assert_eq!(rows.len(), cells.len());
                for (row, (place, id, cells)) in rows.into_iter().zip(cells) {
                    assert_eq!((&row.place, &row.id), (place, id));
                    for (name, value) in cells {
                        assert_eq!(
                            row.columns.get(name).unwrap_or(&Value::Null),
                            value,
                            "{name}"
                        );
                    }
                    assert!(row.columns.keys().all(|name| cells.contains_key(name)));
                }
            }
            (ReadAnswer::Rows(rows), Expected::Samples(samples)) => {
                let found: Vec<_> = rows.iter().map(|row| (row.valid.from, row.columns["value"].clone())).collect();
                let expected: Vec<_> = samples.iter().map(|(at, value)| (*at, Value::Binary(value.clone()))).collect();
                assert_eq!(found, expected);
            }
            (ReadAnswer::Described(description), Expected::Described { def, added, stage }) => {
                assert_eq!(&description.def, def);
                let positions = added
                    .iter()
                    .map(|(name, mark)| (name.clone(), self.position(mark)))
                    .collect::<BTreeMap<_, _>>();
                assert_eq!(description.added, positions);
                match (stage, description.staged.as_slice()) {
                    (None, []) => {}
                    (Some(stage), [actual]) => {
                        assert_eq!(actual.name, stage.name);
                        assert_eq!(actual.owner, stage.owner);
                        assert_eq!(actual.expires_at_micros, stage.expires_at.0);
                        assert_ne!(actual.identity, [0; 32]);
                        assert!(actual.coverage.owners > 0);
                        if let Coverage::GrowsFrom(previous) = stage.coverage {
                            let (identity, coverage) = self.stages[previous];
                            if previous != "uncovered" {
                                assert_eq!(actual.identity, identity);
                            }
                            assert!(actual.coverage.held >= coverage.held);
                            assert!(actual.coverage.missing <= coverage.missing);
                            assert_eq!(actual.coverage.owners, coverage.owners);
                        }
                        self.stages
                            .insert(stage.remember, (actual.identity, actual.coverage));
                    }
                    (expected, actual) => {
                        panic!("expected stages {expected:?}, received {actual:?}")
                    }
                }
            }
            (result, expected) => panic!("expected {expected:?}, received {result:?}"),
        }
    }
}

/// The exclusive end of the keys that start with `prefix`, or none when every byte is maximal.
pub(crate) fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut end = prefix.to_vec();
    while let Some(last) = end.pop() {
        if last != u8::MAX {
            end.push(last + 1);
            return Some(end);
        }
    }
    None
}

/// Run all steps of one vector, asserting its contract and returning unexpected port failures.
pub async fn run(runner: &mut impl Runner, vector: &Vector) -> Result<()> {
    let mut observed = Observations::default();
    for batch in &vector.setup {
        let result = runner.submit(batch).await?;
        assert!(
            matches!(result, Decision::Applied(_)),
            "{} setup: {result:?}",
            vector.name
        );
    }
    for Check {
        operation,
        expected,
    } in &vector.operation
    {
        match operation {
            Operation::Evolution { current, proposed } => {
                let Expected::Evolution(expected) = expected else {
                    panic!("expected evolution outcome")
                };
                assert_eq!(
                    proposed.evolution(current).ok().as_ref(),
                    expected.as_ref(),
                    "{}",
                    vector.name
                );
            }
            Operation::Submit(batch) => observed.decision(runner.submit(batch).await?, expected),
            Operation::SubmitWithLease { batch, issued_at, before, units } => {
                let mut batch = batch.clone();
                batch.generation_lease = Some(Lease { position: observed.position(issued_at), before: *before, units: units.clone() });
                observed.decision(runner.submit(&batch).await?, expected);
            }
            Operation::Read {
                database,
                at,
                query,
            } => {
                let cut = at.map(|mark| observed.position(mark));
                let read = runner.read(*database, cut, query).await?;
                if let Some(cut) = cut {
                    assert_eq!(read.position, cut);
                }
                if matches!(expected, Expected::Rows { .. }) {
                    use rtdb_typed::query::Shape;
                    assert!(
                        matches!(
                            (&query.shape, &read.answer),
                            (Shape::Rows { .. } | Shape::PrimaryRows { .. }, ReadAnswer::Rows(_))
                                | (
                                    Shape::Text { .. } | Shape::Spatial { .. },
                                    ReadAnswer::Ranked(_)
                                )
                                | (Shape::Vector { .. }, ReadAnswer::Nearest(_))
                                | (Shape::Fuse { .. }, ReadAnswer::Fused(_))
                        ),
                        "{}: wrong answer shape: {:?}",
                        vector.name, read.answer
                    );
                }
                observed.answer(read.answer, expected);
            }
            Operation::AnswerGuard {
                query,
                intervening,
                check,
            } => {
                let read = runner.read(Database::Parent, None, query).await?;
                let sealed = read
                    .recorded_answer
                    .expect("the complete read records its answer");
                let written = runner.submit(intervening).await?;
                assert!(matches!(written, Decision::Applied(_)), "{written:?}");
                let mut check = check.clone();
                check.guards.push(sealed.guard());
                observed.decision(runner.submit(&check).await?, expected);
            }
            Operation::GlobalGuards { check, generations } => {
                let mut check = check.clone();
                check.guards.extend(generations.iter().map(|(record, mark)| Guard::Global {
                    record: record.clone(), generation: Version(observed.position(mark)),
                }));
                observed.decision(runner.submit(&check).await?, expected);
            }
            Operation::GlobalGenerations { at, records } => {
                let Expected::GlobalGenerations(expected) = expected else { panic!("expected global generations") };
                let entries = runner.global_generations(observed.position(at), records).await?;
                assert_eq!(entries.len(), records.len());
                assert_eq!(entries.len(), expected.len());
                for ((record, generation), (requested, mark)) in entries.iter().zip(records.iter().zip(expected)) {
                    assert_eq!(record, requested);
                    assert_eq!(*generation, mark.map(|mark| Version(observed.position(mark))));
                }
            }
            Operation::GlobalChanges { keys, resume, save } => {
                let Expected::GlobalChanges { through, edits } = expected else { panic!("expected named global changes") };
                let after = resume.map(|mark| observed.global_cursors[mark]);
                let page = runner.global_changes(keys, after).await?;
                assert_eq!(page.cursor.position, Version(observed.position(through)));
                if let Some(after) = after {
                    assert_eq!(page.cursor.incarnation, after.incarnation);
                }
                assert_eq!(page.changes, edits.iter().map(|(key, mark)| global_changes::Change {
                    key: key.clone(), generation: Version(observed.position(mark)),
                }).collect::<Vec<_>>());
                assert!(observed.global_cursors.insert(*save, page.cursor).is_none());
            }
            Operation::PinFeed { pin, after, until } => {
                assert!(matches!(expected, Expected::Done));
                runner.pin_feed(*pin, observed.position(after), *until).await?;
            }
            Operation::EnrollCursor { pin, at } => {
                assert!(matches!(expected, Expected::Done));
                runner.enroll_cursor(*pin, observed.position(at)).await?;
            }
            Operation::PinnedChanges { pin, after, through, selection } => {
                let Expected::Changes(expected) = expected else { panic!("expected pinned change keys") };
                let rows = runner.pinned_changes(*pin, observed.position(after), observed.position(through), selection).await?;
                let keys = rows.into_iter().map(|change| (change.place, change.id)).collect::<Vec<_>>();
                assert_eq!(&keys, expected, "{}", vector.name);
            }
            Operation::WakeupLayout { wakeup } => {
                let Expected::WakeupLayout { generation, count } = expected else { panic!("expected a wakeup layout") };
                let (actual, lanes) = runner.wakeup_layout(*wakeup).await?;
                assert_eq!((actual, lanes), (Version(observed.position(generation)), *count), "{}", vector.name);
            }
            Operation::WakeupDues { table, wakeup, through, save } => {
                use rtdb_typed::submit::wakeup_lane::WakeupLaneAddress;

                let Expected::WakeupDues { places, generation, count } = expected else { panic!("expected wakeup dues") };
                let dues = runner.wakeup_dues(table, *wakeup, *through).await?;
                let starts = count.ranges().map(|range| range.start()).collect::<BTreeSet<_>>();
                let mut actual = Vec::new();
                for due in &dues {
                    let (place, id, layout, start) = WakeupLaneAddress::lane_parts(&due.row_key).expect("a keyed lane address");
                    assert_eq!((id, layout), (*wakeup, Version(observed.position(generation))), "{}", vector.name);
                    assert!(starts.contains(&start), "{}", vector.name);
                    assert!(!due.event.is_nil());
                    actual.push(place.to_vec());
                }
                assert_eq!(&actual, places, "{}", vector.name);
                if let Some(mark) = save {
                    let [due] = <[WakeupDue; 1]>::try_from(dues).expect("one saved wakeup due");
                    assert!(observed.firings.insert(*mark, due).is_none());
                }
            }
            Operation::WakeupDebt { table, wakeup, place } => {
                let Expected::WakeupDebt { armed, fired, earliest } = expected else { panic!("expected wakeup debt") };
                let debt = runner.wakeup_debt(table, *wakeup, place).await?;
                assert_eq!((debt.armed, debt.fired), (*armed, *fired), "{}", vector.name);
                assert_eq!(debt.earliest_armed_at_micros.is_some(), *earliest, "{}", vector.name);
            }
            Operation::WakeupLane { table, firing, save } => {
                let Expected::WakeupLane { key, generation, revised, count } = expected else { panic!("expected a wakeup lane") };
                let due = observed.firings[firing].clone();
                let lane = runner.wakeup_lane(table, &due).await?;
                let (_, _, _, start) = rtdb_typed::submit::wakeup_lane::WakeupLaneAddress::lane_parts(&due.row_key).expect("a keyed lane address");
                assert_eq!(&lane.key, key, "{}", vector.name);
                assert_eq!(lane.guard.start, start, "{}", vector.name);
                assert_eq!(lane.guard.layout_generation, Version(observed.position(generation)), "{}", vector.name);
                assert_eq!(lane.guard.revised_at, Version(observed.position(revised)), "{}", vector.name);
                let range = count.range(start).expect("the firing's lane belongs to the layout");
                assert_eq!(lane.range, (range.start(), range.end()), "{}", vector.name);
                assert!(observed.lanes.insert(*save, lane.guard).is_none());
            }
            Operation::SettleWakeup { batch, firing, lane, through } => {
                use rtdb_typed::{
                    changes::{WriterChangeCursor, lanes::LaneCommit},
                    submit::wakeup_lane::{WakeupLaneAddress, WakeupLaneMutation, WakeupMutation},
                };

                let due = &observed.firings[firing];
                let (place, wakeup, _, _) = WakeupLaneAddress::lane_parts(&due.row_key).expect("a keyed lane address");
                let mut batch = batch.clone();
                batch.ops.push(Mutation::Wakeup(WakeupMutation::Lane(WakeupLaneMutation {
                    wakeup, place: place.to_vec(),
                    commit: LaneCommit::Advance {
                        lane: observed.lanes[lane], firing: due.event,
                        through: WriterChangeCursor::commit(Version(observed.position(through))),
                        lost: None,
                    },
                })));
                observed.decision(runner.submit(&batch).await?, expected);
            }
            Operation::Seal => {
                assert!(matches!(expected, Expected::Done));
                runner.seal().await?;
            }
            Operation::SealedIndexedChanges { after, selection } => {
                let Expected::SealedIndexed { keys, registry_changed_at } = expected else { panic!("expected a sealed indexed window") };
                let window = runner.sealed_indexed_changes(observed.position(after), selection).await?;
                assert_eq!(&window.keys, keys, "{}", vector.name);
                assert_eq!(window.registry_changed_at, registry_changed_at.map(|mark| observed.position(mark)), "{}", vector.name);
            }
            Operation::ReleaseFeedPin { pin } => {
                assert!(matches!(expected, Expected::Done));
                runner.release_feed_pin(*pin).await?;
            }
            Operation::HeldCensus { pin, table, resume, limit, witness, continuation } => {
                use rtdb_typed::place_census::{Next, Start};

                let Expected::HeldCensusPage { places, more } = expected else { panic!("expected a held census page") };
                let start = match resume {
                    Some(mark) => Start::Resume(observed.continuations[mark].clone()),
                    None => Start::Head,
                };
                let page = runner.place_census(table, start, *limit, Some(*pin)).await?;
                assert_eq!(&page.places, places, "{}", vector.name);
                let Next::HeldRange { continuation: next, witness: seal } = page.next else {
                    panic!("{}: a held census page carries its range witness", vector.name)
                };
                assert!(!seal.is_empty());
                assert_eq!(next.is_some(), *more, "{}", vector.name);
                assert!(observed.witnesses.insert(*witness, seal).is_none());
                if let Some(next) = next {
                    assert!(observed.continuations.insert(*continuation, next).is_none());
                }
            }
            Operation::PlaceCensus { at, table, witness } => {
                use rtdb_typed::place_census::{Next, Start};

                let Expected::CensusPages(pages) = expected else { panic!("expected census pages") };
                assert!(!pages.is_empty());
                let at = observed.position(at);
                let mut start = Start::At(at);
                let mut pages = pages.iter().peekable();
                while let Some(places) = pages.next() {
                    let page = runner.place_census(table, start, NonZeroUsize::MIN, None).await?;
                    assert_eq!(page.position, at);
                    assert_eq!(&page.places, places);
                    match page.next {
                        Next::Continuation(cursor) if pages.peek().is_some() && !cursor.is_empty() => {
                            start = Start::Resume(cursor);
                        }
                        Next::Witness(seal) if pages.peek().is_none() && !seal.is_empty() => {
                            assert!(observed.witnesses.insert(*witness, seal).is_none());
                            break;
                        }
                        _ => panic!("expected a continuation before the final census page and a witness on it"),
                    }
                }
            }
            Operation::EmptyRange { table, place, index, lower, upper, after, witness } => {
                use rtdb_typed::{filter::{Predicate, ValidSelect}, query::Shape};

                let Expected::FirstOccupied(expected) = expected else { panic!("expected empty range") };
                let query = Query {
                    predicate: Predicate {
                        table: table.clone(), places: [place.clone()].into(), families: Default::default(),
                        valid: ValidSelect::All, filter: None,
                    },
                    shape: Shape::EmptyRange {
                        index: (*index).into(), after: Version(observed.position(after)),
                        lower: lower.clone(), upper: upper.clone(),
                    },
                    staged: Default::default(), section_after: None,
                };
                let read = runner.read(Database::Parent, None, &query).await?;
                assert_eq!(read.answer, ReadAnswer::EmptyRange {
                    first_occupied: expected.map(|mark| Version(observed.position(mark))),
                });
                match (witness, read.witness) {
                    (Some(mark), Some(sealed)) if !sealed.is_empty() => {
                        assert!(observed.witnesses.insert(*mark, sealed).is_none());
                    }
                    (None, None) => {}
                    _ => panic!("only an empty range must issue a witness"),
                }
            }
            Operation::WitnessedRead { query, save } => {
                let read = runner.read(Database::Parent, None, query).await?;
                observed.answer(read.answer, expected);
                let witness = read.witness.filter(|bytes| !bytes.is_empty()).expect("the answer has a sealed witness");
                assert!(observed.witnesses.insert(*save, witness).is_none());
            }
            Operation::RecordedRead { query, save } => {
                let read = runner.read(Database::Parent, None, query).await?;
                observed.answer(read.answer, expected);
                let held = read.recorded_answer.expect("the complete read records its answer");
                assert!(observed.answers.insert(*save, held).is_none());
            }
            Operation::InterestEvents { after, through, target } => {
                let Expected::InterestEvents { events, ranges, invalidated } = expected else {
                    panic!("expected interest events")
                };
                let interest = match target {
                    InterestTarget::Selection(selection) => Interest::Selection(selection.clone()),
                    InterestTarget::HeldAnswer(mark) => Interest::HeldAnswer { sealed: observed.answers[mark].sealed.clone(), recipe: None },
                    InterestTarget::HeldAnswerWithRecipe(mark) => Interest::HeldAnswer {
                        sealed: observed.answers[mark].sealed.clone(), recipe: Some(observed.answers[mark].recipe.clone()),
                    },
                };
                let actual = runner.interest_events(observed.position(after), observed.position(through), &interest).await?;
                let actual_events = actual.events.iter()
                    .map(|(at, change)| (*at, change.place.clone(), change.id.clone(), EventKind::of(&change.action)))
                    .collect::<Vec<_>>();
                let expected_events = events.iter()
                    .map(|(mark, place, id, kind)| (observed.position(mark), place.clone(), id.clone(), *kind))
                    .collect::<Vec<_>>();
                assert_eq!(actual_events, expected_events, "{}", vector.name);
                let expected_ranges = ranges.iter()
                    .map(|(place, mark)| (rtdb_value::place::place_key_range(place).expect("a valid place").0, observed.position(mark)))
                    .collect::<BTreeMap<_, _>>();
                assert_eq!(actual.ranges, expected_ranges, "{}", vector.name);
                assert_eq!(actual.invalidated, invalidated.map(|mark| observed.position(mark)), "{}", vector.name);
            }
            Operation::WitnessGuard { check, witness } => {
                let mut check = check.clone();
                check.guards.push(Guard::Witnessed { sealed: observed.witnesses[witness].clone() });
                observed.decision(runner.submit(&check).await?, expected);
            }
            Operation::CountContributors { query, at, columns, after } => {
                use rtdb_typed::{count_contributors::Request, query::Shape};

                let Expected::CountContributors { count, rows } = expected else { panic!("expected a count contributor page") };
                let at = observed.position(at);
                let original = runner.read(Database::Parent, Some(at), query).await?;
                assert_eq!(original.position, at);
                assert_eq!(original.answer, ReadAnswer::Count(*count));
                assert!(original.count_contributors.is_none());
                let held = original.recorded_answer.expect("the count has a recorded answer");
                let mut query = query.clone();
                query.shape = Shape::CountContributors(Request {
                    handle: held.sealed, answer_recipe: held.recipe, columns: columns.clone(), after: after.clone(),
                });
                let read = runner.read(Database::Parent, Some(at), &query).await?;
                assert_eq!(read.position, at);
                let page = read.count_contributors.expect("the answer has a count contributor page");
                assert_eq!(page.next, None);
                assert_eq!(page.contributors.len(), rows.len());
                for (contributor, row) in page.contributors.iter().zip(rows) {
                    assert_eq!((&contributor.place, &contributor.id), (&row.place, &row.id));
                    assert_eq!(contributor.units, row.units);
                    assert_eq!(contributor.valid, row.valid);
                    assert_eq!(contributor.columns, row.columns);
                    assert_eq!(contributor.occurrence.as_ref().map(|occurrence| occurrence.position), Some(at));
                }
            }
            Operation::Changes {
                after,
                through,
                selection,
            } => {
                let rows = runner
                    .changes(
                        observed.position(after),
                        observed.position(through),
                        selection,
                    )
                    .await?;
                let literal = selection.literal_union();
                let admitted = literal.as_ref().unwrap_or(selection);
                for change in &rows {
                    assert!(admitted.admits_place(&change.place));
                    let after = match &change.action { ChangeAction::Put(row) => Some(row), _ => None };
                    for row in change.before.iter().chain(after) {
                        assert!(admitted.matches(row));
                        assert_eq!((&row.place, &row.id), (&change.place, &change.id));
                    }
                }
                match expected {
                    Expected::Changes(expected) => {
                        let keys = rows.into_iter().map(|change| (change.place, change.id)).collect::<Vec<_>>();
                        assert_eq!(&keys, expected);
                    }
                    Expected::ChangeImages(images) => {
                        // A full-image consumer may discard transition evidence, even
                        // when the same clear point edit supplies it on a native feed.
                        assert_eq!(rows.len(), images.len(), "{}", vector.name);
                        for (row, image) in rows.iter().zip(images) {
                            assert_eq!((&row.place, &row.id, &row.before, &row.action),
                                (&image.place, &image.id, &image.before, &image.action), "{}", vector.name);
                            if let Some(matched) = row.matched {
                                assert!(matched <= 1 && matched as usize == row.before.len());
                                assert!(matches!(row.action, ChangeAction::Put(_))
                                    || (row.action == ChangeAction::Delete && matched == 1));
                            }
                            if vector.features.contains(&"typed.change-transition") {
                                assert_eq!(row.matched, image.matched, "{}", vector.name);
                            }
                        }
                    }
                    _ => panic!("expected change keys or images"),
                }
            }
            Operation::Dues {
                table,
                place,
                through,
            } => {
                let Expected::Dues(expected) = expected else {
                    panic!("expected dues")
                };
                assert_eq!(&runner.dues(table, place, *through).await?, expected);
            }
            Operation::AwaitCoverage { query, until } => {
                runner.await_coverage(query, *until).await?
            }
            Operation::WaitUntil(time) => runner.wait_until(*time).await?,
            Operation::Fork { at } => runner.fork(observed.position(at)).await?,
            Operation::MintBoundUnit { place, subject, mint_ms, tag, save } => {
                assert!(matches!(expected, Expected::Done));
                let cell = runner.binding_cell(place, subject)?;
                let unit = BoundUnit::new_dated(cell, *mint_ms, *tag).expect("a valid bound unit");
                assert!(observed.bound_units.insert(*save, unit).is_none());
            }
            Operation::SubmitBound { database, batch, table, row, place, subject, intent } => {
                let intent = match *intent {
                    BoundIntentSpec::Propose(unit) => BindingIntent::Propose(observed.bound_units[unit]),
                    BoundIntentSpec::Attach { unit, descendant } => BindingIntent::Attach {
                        unit: observed.bound_units[unit],
                        descendant: runner.database_id(descendant)?,
                    },
                    BoundIntentSpec::Adopt { unit, descendant } => BindingIntent::Adopt {
                        unit: observed.bound_units[unit],
                        descendant: runner.database_id(descendant)?,
                    },
                };
                let mut batch = batch.clone();
                batch.ops.push(Mutation::PutBound {
                    table: table.clone(),
                    row: row.clone(),
                    bindings: vec![BindingRef { place: place.clone(), subject: *subject, intent }],
                });
                observed.decision(runner.submit_on(*database, &batch).await?, expected);
            }
            Operation::EraseBoundUnit { database, batch, unit, permit } => {
                let mut batch = batch.clone();
                batch.ops.push(Mutation::Erase(EraseUnits {
                    units: [observed.bound_units[unit].bytes()].into(),
                    permit: *permit,
                    hold: None,
                    requested_at: None,
                }));
                observed.decision(runner.submit_on(*database, &batch).await?, expected);
            }
            Operation::DeleteAttachment { database, batch, place, unit } => {
                let mut batch = batch.clone();
                batch.ops.push(Mutation::Delete {
                    table: binding::attachment_table(),
                    place: place.clone(),
                    id: observed.bound_units[unit].anchor().digest().0.to_vec(), units: Default::default(),
                });
                observed.decision(runner.submit_on(*database, &batch).await?, expected);
            }
            Operation::FamilySubjectPage { database, routes, subject, ceiling, limit, resume, save } => {
                let Expected::SubjectHits { hits, more } = expected else {
                    panic!("expected subject hits")
                };
                let ceiling = ceiling.map(|mark| {
                    observed.subject_pages.get(mark).map(|(c, _)| *c).unwrap_or_else(|| observed.position(mark))
                });
                // One candidate per exchange. Preserve the member ceiling
                // through filtered candidates and empty table transitions.
                let mut position = resume.and_then(|mark| observed.subject_pages[mark].1.clone());
                let mut fixed = ceiling;
                let mut found = Vec::new();
                let page = loop {
                    let remaining = limit.checked_sub(u32::try_from(found.len())?).ok_or("excess family hits")?;
                    let mut page = runner.family_subject_member_page(
                        *database, routes, *subject, fixed, remaining, position.clone(),
                    ).await?;
                    assert_eq!(page.ceiling, *fixed.get_or_insert(page.ceiling), "{}", vector.name);
                    assert!(page.rows_scanned <= 1 && page.hits.len() <= page.rows_scanned as usize, "{}", vector.name);
                    if page.next.is_some() { assert_ne!(page.next, position, "{}", vector.name); }
                    found.append(&mut page.hits);
                    if page.next.is_none() || found.len() == *limit as usize { break page; }
                    position = page.next;
                };
                let expected_hits: Vec<_> = hits.iter().map(|(db, unit_mark, place)| Ok::<_, Box<dyn std::error::Error + Send + Sync>>(SubjectHit {
                    member_database_id: runner.database_id(*db)?,
                    unit: observed.bound_units[unit_mark],
                    place: place.clone(),
                })).collect::<Result<_>>()?;
                assert_eq!(found, expected_hits, "{}", vector.name);
                assert_eq!(page.next.is_some(), *more, "{}", vector.name);
                if let Some(mark) = save {
                    assert!(observed.subject_pages.insert(*mark, (page.ceiling, page.next)).is_none());
                }
            }
            Operation::RaiseFloor { through } => {
                use rtdb_history::history_pin::{FloorClamp, FloorHolder, RaisedFloor};
                let requested = observed.position(through);
                let RaisedFloor { floor, clamp } = runner.raise_floor(requested).await?;
                assert_eq!(clamp.map(|c| c.at), (floor < requested).then_some(floor), "{}", vector.name);
                match expected {
                    Expected::FloorPinnedAt(pinned) => {
                        assert_eq!(floor, observed.position(pinned));
                        assert_eq!(clamp, Some(FloorClamp { at: floor, holder: FloorHolder::ForkBirth }));
                    }
                    Expected::FloorAtMost(pinned) => {
                        // A shared fixture can already hold an earlier cut. At the enrolled
                        // position itself the binding cause has to be the live cursor.
                        let enrolled = observed.position(pinned);
                        assert!(floor <= enrolled, "{}", vector.name);
                        if floor == enrolled {
                            assert_eq!(clamp, Some(FloorClamp { at: floor, holder: FloorHolder::Hold }));
                        }
                    }
                    _ => panic!("expected a pinned floor"),
                }
            }
        }
    }
    Ok(())
}
