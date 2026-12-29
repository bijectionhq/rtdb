//! Internal database contracts shared by RTDB test targets.
//!
//! Each vector requires an isolated table namespace and a runner starting on its parent database.

#![forbid(unsafe_code)]

mod client;
mod checks;
pub mod hosted;
mod kind;
pub mod vectors;

use std::{collections::{BTreeMap, BTreeSet}, future::Future};

use rtdb_client_api::{
    DatabaseId,
    Decision as ClientDecision,
    LogId,
    RetryIdentity,
    Submit,
    changes::ChangeAction,
    interest::Selection,
    query::{self, Answer, Group, Query},
    Described,
    submit::{Guard, HistoryWindow, Mutation, Refusal},
};
use rtdb_schema::model::{PrimaryKey, Row, TableDef, Value};
use rtdb_value::timestamp::Timestamp;

pub use checks::EventKind;
pub use hosted::HostedCase;
pub use vectors::bounded_request;
pub use kind::RefusalKind;
pub use client::check_database;
pub use checks::applied_position;
pub use vectors::vectors;

pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
pub type Mark = &'static str;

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
    pub within: Option<HistoryWindow>,
}

impl Batch {
    pub fn request(&self, database: DatabaseId, retry_key: RetryIdentity) -> Submit {
        Submit {
            database_id: LogId::of(database).bytes(),
            retry_key,
            blinding: None,
            guards: self.guards.clone(),
            ops: self.ops.clone(),
            within: self.within,
        }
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

#[derive(Clone, Debug)]
pub enum Operation {
    Evolution {
        current: TableDef,
        proposed: TableDef,
    },
    Submit(Batch),
    Read {
        database: Database,
        at: Option<Mark>,
        query: Query,
    },
    /// Terminally seal the parent. A shared hosted fixture cannot, so the hosted run skips these vectors.
    Seal,
    SealedIndexedChanges { after: Mark, selection: Selection },
    Fork { at: Mark },
    Evidence(Evidence),
    Timeline(Timeline),
}

/// Reading, saving and redeeming evidence across steps.
#[derive(Clone, Debug)]
pub enum Evidence {
    AnswerGuard {
        query: Query,
        intervening: Batch,
        check: Batch,
    },
    WitnessedRead { query: Query, save: Mark },
    /// Read at the head and hold the committed answer for a later interest.
    RecordedRead { query: Query, save: Mark },
    WitnessGuard {
        check: Batch,
        witness: Mark,
    },
    /// Redeem after `after`, the last contributor an earlier page delivered, or from the first.
    CountContributors { query: Query, at: Mark, columns: BTreeSet<String>, after: Option<ContributorCursor> },
}

/// Operations on a live history, including advancing its floor.
#[derive(Clone, Debug)]
pub enum Timeline {
    InterestEvents { after: Mark, through: Mark, target: Selection },
    Changes {
        after: Mark,
        through: Mark,
        selection: Selection,
    },
    AwaitCoverage {
        query: Query,
        until: Timestamp,
    },
    WaitUntil(Timestamp),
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
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum Decision {
    Applied(Receipt),
    Validated,
    Refused(Refusal),
}

impl Decision {
    /// Whether this is `expected`, as far as the runner hears it.
    pub fn refuses(&self, expected: &Refusal) -> bool {
        checks::refusal_payload(self) == Some(expected)
    }
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum ReadAnswer {
    Rows(Vec<Row>),
    /// A page of rows that another one follows, after `resume`.
    Page { rows: Vec<Row>, resume: rtdb_client_api::filter::Keyset },
    Ranked(Vec<Row>),
    Nearest(Vec<Row>),
    Fused(Vec<Row>),
    Count(u64),
    Groups(Vec<Group>),
    Total { count: u64, sums: Vec<i128> },
    Described(Described),
    InvalidQuery,
    UnknownTable,
}

impl ReadAnswer {
    pub fn complete<C: std::fmt::Debug, D: std::fmt::Debug>(answer: Answer<rtdb_client_api::AdapterRow, C, D>) -> Result<Self> {
        if let Answer::Rows { rows, resume: Some(resume) } = answer {
            return Ok(Self::Page { rows: rows.into_iter().map(|(row, _)| row).collect(), resume });
        }
        checks::whole_answer(answer).map(Self::from_whole).map_err(|other| format!("unexpected typed answer {other:?}").into())
    }

    fn from_whole(whole: checks::WholeAnswer<rtdb_client_api::AdapterRow>) -> Self {
        use checks::WholeAnswer;
        match whole {
            WholeAnswer::Rows(rows) => Self::Rows(rows.into_iter().map(|(row, _)| row).collect()),
            WholeAnswer::Ranked(rows) => Self::Ranked(rows.into_iter().map(|((row, _), _)| row).collect()),
            WholeAnswer::Nearest(rows) => Self::Nearest(rows.into_iter().map(|((row, _), _)| row).collect()),
            WholeAnswer::Fused(rows) => Self::Fused(rows.into_iter().map(|(hit, _)| hit.row.0).collect()),
            WholeAnswer::Count(value) => Self::Count(value),
            WholeAnswer::Groups(groups) => Self::Groups(groups),
            WholeAnswer::Total { count, sums } => Self::Total { count, sums },
            WholeAnswer::Described(description) => Self::Described(description),
        }
    }
}

#[derive(Clone, Debug)]
pub struct ContributorCursor {
    pub key: Vec<u8>,
    pub valid_from: i64,
    pub delivered: u64,
}

pub struct ContributorPage {
    pub more: bool,
    pub rows: Vec<(Row, Option<u64>)>,
}

pub struct Read {
    pub position: u64,
    pub answer: ReadAnswer,
    pub witness: Option<Vec<u8>>,
    pub query_witness: Option<rtdb_client_api::QueryWitness>,
    pub count_contributors: Option<ContributorPage>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub struct Change {
    pub matched: Option<u32>,
    pub place: Vec<u8>,
    pub id: Vec<u8>,
    pub before: Vec<Row>,
    pub action: ChangeAction,
}

/// One complete page of an indexed window over a terminally sealed database.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct SealedWindow {
    pub keys: Vec<(Vec<u8>, Vec<u8>)>,
    /// The first cut whose admitted membership differs, which ends the window.
    pub registry_changed_at: Option<u64>,
}

/// Positioned events of one interest after a cursor, with its range completeness and any invalidation.
#[derive(Clone, Debug, Default)]
pub struct InterestEvents {
    pub events: Vec<(u64, Change)>,
    /// The inclusive version delivered for each named range, keyed by its start.
    pub ranges: BTreeMap<Vec<u8>, u64>,
    pub invalidated: Option<u64>,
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
    CountContributors { count: u64, rows: Vec<rtdb_schema::model::Row> },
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
    SealedIndexed { keys: Vec<(Vec<u8>, Vec<u8>)>, registry_changed_at: Option<Mark> },
    FloorPinnedAt(Mark),
    Done,
}

#[derive(Clone, Debug)]
pub struct Stage {
    pub remember: Mark,
    pub name: &'static str,
    pub definition_digest: [u8; 32],
    pub declared_at: Timestamp,
    pub coverage: Coverage,
}

/// Native probes for the memory and protocol tests, including operations outside Database.
pub trait Runner {
    fn total_frame(live_at: Timestamp, moving_valid_time: bool) -> query::Shape;
    fn contributor_request(held: rtdb_client_api::QueryWitness, columns: BTreeSet<String>, after: Option<ContributorCursor>) -> query::Shape;
    fn submit(&mut self, batch: &Batch) -> impl Future<Output = Result<Decision>>;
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
        selection: &Selection,
    ) -> impl Future<Output = Result<InterestEvents>>;
    fn seal(&mut self) -> impl Future<Output = Result<()>>;
    fn sealed_indexed_changes(&mut self, after: u64, selection: &Selection) -> impl Future<Output = Result<SealedWindow>>;
    fn await_coverage(
        &mut self,
        query: &Query,
        until: Timestamp,
    ) -> impl Future<Output = Result<()>>;
    fn wait_until(&mut self, time: Timestamp) -> impl Future<Output = Result<()>>;
    fn fork(&mut self, at: u64) -> impl Future<Output = Result<()>>;
    fn raise_floor(&mut self, through: u64) -> impl Future<Output = Result<rtdb_client_api::RaisedFloor<rtdb_client_api::Cut>>>;
}

#[derive(Default)]
struct Observations {
    receipts: BTreeMap<Mark, Receipt>,
    stages: BTreeMap<Mark, ([u8; 32], (u64, u64, u32))>,
    witnesses: BTreeMap<Mark, Vec<u8>>,
    answers: BTreeMap<Mark, rtdb_client_api::QueryWitness>,
}

impl Observations {
    fn receipt_position(&self, mark: Mark) -> u64 {
        self.receipts[mark].position
    }

    fn decision(&mut self, result: Decision, expected: &Expected) {
        match (result, expected) {
            (Decision::Applied(receipt), Expected::Applied { mark, adds }) => {
                assert!(checks::named_digest(&receipt.digest));
                assert_eq!(&receipt.adds, adds);
                assert!(self.receipts.insert(*mark, receipt).is_none());
            }
            (Decision::Applied(receipt), Expected::Replay(mark)) => {
                assert_eq!(receipt, self.receipts[mark]);
            }
            (Decision::Validated, Expected::Validated) => {}
            (Decision::Refused(cause), _) => self.refusal(cause, expected),
            (result, expected) => panic!("expected {expected:?}, received {result:?}"),
        }
    }

    fn refusal(&mut self, cause: Refusal, expected: &Expected) {
        match (cause, expected) {
            (Refusal::AssertFailed { guard, competitor }, Expected::Refused(
                Refusal::AssertFailed { guard: wanted, competitor: target },
            )) => assert!(checks::failed_guard(guard, competitor, *wanted, *target)),
            (Refusal::AssertFailed { guard, competitor },
                Expected::Refused(Refusal::GlobalChangedAt { guard: wanted })) =>
                assert!(checks::moved_generation(guard, competitor, *wanted)),
            (cause, Expected::Refused(wanted)) => assert_eq!(&cause, wanted),
            (Refusal::IndexBuilding { mutation, coverage }, Expected::IndexBuilding { mutation: wanted }) => {
                assert!(checks::building(mutation, *wanted, coverage.owners, coverage.missing));
                self.stages.insert("uncovered", ([0; 32], (coverage.held, coverage.missing, coverage.owners)));
            }
            (Refusal::BasisAfterPredecessor { guard, predecessor }, Expected::FutureBasis { guard: wanted, at_least }) => {
                assert!(checks::future_basis(guard, *wanted, predecessor.0, self.receipt_position(at_least)));
            }
            (cause, expected) => panic!("expected {expected:?}, received {cause:?}"),
        }
    }

    fn answer(&mut self, asked: &Query, answer: ReadAnswer, expected: &Expected) {
        match (answer, expected) {
            (result, Expected::Read(expected)) => assert_eq!(&result, expected, "{asked:?}"),
            (
                ReadAnswer::Rows(rows)
                | ReadAnswer::Ranked(rows)
                | ReadAnswer::Nearest(rows)
                | ReadAnswer::Fused(rows),
                Expected::Rows { cells },
            ) => {
                Self::rows(rows, cells);
            }
            (ReadAnswer::Rows(rows), Expected::Samples(samples)) => {
                let found: Vec<_> = rows.iter().map(|row| (row.valid.from, row.columns["value"].clone())).collect();
                let expected: Vec<_> = samples.iter().map(|(at, value)| (*at, Value::Binary(value.clone()))).collect();
                assert_eq!(found, expected);
            }
            (ReadAnswer::Described(description), Expected::Described { def, added, stage }) => {
                self.description(description, def, added, stage.as_ref());
            }
            (result, expected) => panic!("expected {expected:?}, received {result:?}"),
        }
    }

    fn rows(rows: Vec<Row>, expected: &[(Vec<u8>, Vec<u8>, BTreeMap<String, Value>)]) {
        assert_eq!(rows.len(), expected.len());
        for (row, (place, id, cells)) in rows.into_iter().zip(expected) {
            assert_eq!((&row.key.prefix, &row.key.suffix), (place, id));
            for (name, value) in cells {
                let equal = row.columns.get(name).map(|found| found == value);
                assert!(checks::cell(equal, matches!(value, Value::Null)), "{name}: expected {value:?}");
            }
            assert!(row.columns.keys().all(|name| cells.contains_key(name)));
        }
    }

    fn description(&mut self, description: Described, def: &TableDef, added: &BTreeMap<String, Mark>, stage: Option<&Stage>) {
        assert_eq!(&description.def, def);
        let positions = added.iter().map(|(name, mark)| (name.clone(), self.receipt_position(mark))).collect::<BTreeMap<_, _>>();
        assert_eq!(description.added, positions);
        match (stage, description.staged.as_slice()) {
            (None, []) => {}
            (Some(stage), [actual]) => {
                assert_eq!(actual.name, stage.name);
                assert_eq!(actual.definition_digest, stage.definition_digest);
                assert!(checks::stage_identity(&actual.identity, actual.coverage.owners,
                    actual.declared_at_micros, stage.declared_at.0));
                let counts = (actual.coverage.held, actual.coverage.missing, actual.coverage.owners);
                if let Coverage::GrowsFrom(previous) = stage.coverage {
                    let (identity, coverage) = self.stages[previous];
                    assert!(checks::progressed(previous == "uncovered", actual.identity == identity,
                        coverage, counts));
                }
                self.stages.insert(stage.remember, (actual.identity, counts));
            }
            (expected, actual) => panic!("expected stages {expected:?}, received {actual:?}"),
        }
    }
}

/// Run all steps of one vector, asserting its contract and returning unexpected port failures.
pub async fn run(runner: &mut impl Runner, vector: &Vector) -> Result<()> {
    let mut observed = Observations::default();
    for batch in &vector.setup {
        let result = runner.submit(batch).await?;
        assert!(
            checks::applied_position(&result).is_some(),
            "{} setup: {result:?}",
            vector.name
        );
    }
    for step in &vector.operation {
        observed.execute(runner, vector, step).await?;
    }
    Ok(())
}

impl Observations {
    async fn execute(&mut self, runner: &mut impl Runner, vector: &Vector, step: &Check) -> Result<()> {
        let Check { operation, expected } = step;
        match operation {
            Operation::Submit(batch) => self.decision(runner.submit(batch).await?, expected),
            Operation::Read { database, at, query } => self.read(runner, vector, *database, *at, query, expected).await?,
            Operation::Evidence(evidence) => self.evidence(runner, evidence, expected).await?,
            Operation::Timeline(timeline) => self.timeline(runner, vector, timeline, expected).await?,
            Operation::Evolution { current, proposed } => Self::evolution(vector, current, proposed, expected),
            Operation::Seal => Self::seal(runner, expected).await?,
            Operation::Fork { at } => runner.fork(self.receipt_position(at)).await?,
            Operation::SealedIndexedChanges { after, selection } => self.sealed(runner, vector, after, selection, expected).await?,
        }
        Ok(())
    }

    fn evolution(vector: &Vector, current: &TableDef, proposed: &TableDef, expected: &Expected) {
        let Expected::Evolution(expected) = expected else { panic!("expected evolution outcome") };
        assert_eq!(proposed.evolution(current).ok().as_ref(), expected.as_ref(), "{}", vector.name);
    }

    async fn seal(runner: &mut impl Runner, expected: &Expected) -> Result<()> {
        assert!(matches!(expected, Expected::Done));
        runner.seal().await
    }

    async fn evidence(&mut self, runner: &mut impl Runner, evidence: &Evidence, expected: &Expected) -> Result<()> {
        match evidence {
            Evidence::AnswerGuard { query, intervening, check } => {
                self.answer_guard(runner, query, intervening, check, expected).await?;
            }
            Evidence::WitnessGuard { check, witness } => {
                let mut check = check.clone();
                check.guards.push(Guard::Witnessed { sealed: self.witnesses[witness].clone() });
                self.decision(runner.submit(&check).await?, expected);
            }
            Evidence::WitnessedRead { query, save } => {
                let read = runner.read(Database::Parent, None, query).await?;
                self.answer(query, read.answer, expected);
                let witness = checks::sealed_witness(read.witness).expect("the answer has a sealed witness");
                assert!(self.witnesses.insert(*save, witness).is_none());
            }
            Evidence::RecordedRead { query, save } => {
                let read = runner.read(Database::Parent, None, query).await?;
                self.answer(query, read.answer, expected);
                let held = read.query_witness.expect("the complete read records its answer");
                assert!(self.answers.insert(*save, held).is_none());
            }
            Evidence::CountContributors { query, at, columns, after } => {
                self.contributors(runner, query, at, columns, after, expected).await?;
            }
        }
        Ok(())
    }

    async fn answer_guard(&mut self, runner: &mut impl Runner, query: &Query,
        intervening: &Batch, check: &Batch, expected: &Expected) -> Result<()> {
        let read = runner.read(Database::Parent, None, query).await?;
        let sealed = read.query_witness.expect("the complete read records its answer");
        let written = runner.submit(intervening).await?;
        assert!(checks::applied_position(&written).is_some(), "{written:?}");
        let mut check = check.clone();
        check.guards.push(Guard::Query(sealed));
        self.decision(runner.submit(&check).await?, expected);
        Ok(())
    }

    async fn read(&mut self, runner: &mut impl Runner, vector: &Vector, database: Database,
        at: Option<Mark>, query: &Query, expected: &Expected) -> Result<()> {
        let cut = at.map(|mark| self.receipt_position(mark));
        let read = runner.read(database, cut, query).await?;
        self.check_read(vector, query, cut, read.position, read.answer, expected);
        Ok(())
    }

    fn check_read(&mut self, vector: &Vector, query: &Query, cut: Option<u64>, position: u64, answer: ReadAnswer, expected: &Expected) {
        assert!(checks::at_cut(cut, position), "expected cut {cut:?}, received {}", position);
        assert!(checks::row_shape(expected, &query.shape, &answer),
            "{}: wrong answer shape: {:?}", vector.name, answer);
        self.answer(query, answer, expected);
    }

    async fn contributors<R: Runner>(&self, runner: &mut R, query: &Query, at: Mark,
        columns: &BTreeSet<String>, after: &Option<ContributorCursor>, expected: &Expected) -> Result<()> {
        let Expected::CountContributors { count, rows } = expected else { panic!("expected a count contributor page") };
        let at = self.receipt_position(at);
        let original = runner.read(Database::Parent, Some(at), query).await?;
        assert!(checks::count_origin(&original.answer, *count, original.position, at,
            original.count_contributors.is_some()));
        let held = original.query_witness.expect("the count has a recorded answer");
        let mut query = query.clone();
        query.shape = R::contributor_request(held, columns.clone(), after.clone());
        let read = runner.read(Database::Parent, Some(at), &query).await?;
        assert_eq!(read.position, at);
        let page = read.count_contributors.expect("the answer has a count contributor page");
        assert!(checks::contributor_page(page.more, page.rows.len(), rows.len()));
        for ((contributor, position), row) in page.rows.iter().zip(rows) {
            assert_eq!(contributor.key, row.key);
            assert_eq!(contributor.units, row.units);
            assert_eq!(contributor.valid, row.valid);
            assert_eq!(contributor.columns, row.columns);
            assert_eq!(*position, Some(at));
        }
        Ok(())
    }

    async fn sealed(&self, runner: &mut impl Runner, vector: &Vector, after: Mark,
        selection: &Selection, expected: &Expected) -> Result<()> {
        let Expected::SealedIndexed { keys, registry_changed_at } = expected else { panic!("expected a sealed indexed window") };
        let window = runner.sealed_indexed_changes(self.receipt_position(after), selection).await?;
        assert_eq!(&window.keys, keys, "{}", vector.name);
        assert_eq!(window.registry_changed_at, registry_changed_at.map(|mark| self.receipt_position(mark)), "{}", vector.name);
        Ok(())
    }

    async fn timeline(&self, runner: &mut impl Runner, vector: &Vector, timeline: &Timeline, expected: &Expected) -> Result<()> {
        match timeline {
            Timeline::InterestEvents { after, through, target } => {
                self.events(runner, vector, after, through, target, expected).await?;
            }
            Timeline::Changes { after, through, selection } => {
                let rows = runner.changes(self.receipt_position(after), self.receipt_position(through), selection).await?;
                Self::admitted(selection, &rows);
                Self::images(vector, rows, expected);
            }
            Timeline::AwaitCoverage { query, until } => {
                runner.await_coverage(query, *until).await?
            }
            Timeline::WaitUntil(time) => runner.wait_until(*time).await?,
            Timeline::RaiseFloor { through } => {
                self.raise_floor(runner, vector, through, expected).await?;
            }
        }
        Ok(())
    }

    async fn events(&self, runner: &mut impl Runner, vector: &Vector, after: Mark, through: Mark,
        target: &Selection, expected: &Expected) -> Result<()> {
        let Expected::InterestEvents { events, ranges, invalidated } = expected else {
            panic!("expected interest events")
        };
        let actual = runner.interest_events(self.receipt_position(after), self.receipt_position(through), target).await?;
        let actual_events = actual.events.iter()
            .map(|(at, change)| (*at, change.place.clone(), change.id.clone(), EventKind::of(&change.action)))
            .collect::<Vec<_>>();
        let expected_events = events.iter()
            .map(|(mark, place, id, kind)| (self.receipt_position(mark), place.clone(), id.clone(), *kind))
            .collect::<Vec<_>>();
        assert_eq!(actual_events, expected_events, "{}", vector.name);
        let expected_ranges = ranges.iter()
            .map(|(place, mark)| (PrimaryKey { prefix: place.clone(), suffix: Vec::new() }.encoded(), self.receipt_position(mark)))
            .collect::<BTreeMap<_, _>>();
        assert_eq!(actual.ranges, expected_ranges, "{}", vector.name);
        assert_eq!(actual.invalidated, invalidated.map(|mark| self.receipt_position(mark)), "{}", vector.name);
        Ok(())
    }

    fn admitted(selection: &Selection, rows: &[Change]) {
        let literal = selection.literal_union();
        let admitted = literal.as_ref().unwrap_or(selection);
        for change in rows {
            assert!(admitted.admits_place(&change.place));
            let after = checks::after_image(&change.action);
            for row in change.before.iter().chain(after) {
                assert!(admitted.matches(row));
                assert_eq!((&row.key.prefix, &row.key.suffix), (&change.place, &change.id));
            }
        }
    }

    fn images(vector: &Vector, rows: Vec<Change>, expected: &Expected) {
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
                    assert!(checks::transition(&row.action, row.before.len(), row.matched, image.matched,
                        vector.features.contains(&"typed.change-transition")), "{}", vector.name);
                }
            }
            _ => panic!("expected change keys or images"),
        }
    }

    async fn raise_floor(&self, runner: &mut impl Runner, vector: &Vector, through: Mark, expected: &Expected) -> Result<()> {
        use rtdb_client_api::{FloorHolder, RaisedFloor};
        let requested = self.receipt_position(through);
        let RaisedFloor { floor, clamp } = runner.raise_floor(requested).await?;
        let floor = floor.basis.position();
        let Expected::FloorPinnedAt(pinned) = expected else { panic!("expected a pinned floor") };
        let birth = self.receipt_position(pinned);
        assert!(checks::pinned_floor(floor, requested, birth, clamp.map(|c| (c.at, c.holder == FloorHolder::ForkBirth))),
            "{}: expected fork pin at {birth} below {requested}, received {floor} with {clamp:?}", vector.name);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{ChangeAction, EventKind, Refusal, RefusalKind};

    #[test]
    fn event_kinds_distinguish_deletion_from_both_forms_of_erasure() {
        let deleted = EventKind::of(&ChangeAction::Delete);
        let erased = EventKind::of(&ChangeAction::Erased);
        let address = EventKind::of(&ChangeAction::ErasedAddress);
        assert_eq!([deleted, erased, address], [EventKind::Delete, EventKind::Erased, EventKind::ErasedAddress]);
        assert_ne!(deleted, erased);
        assert_ne!(deleted, address);
        assert_ne!(erased, address);
    }

    #[test]
    fn unread_evidence_and_global_changes_form_distinct_refusal_classes() {
        let unread = RefusalKind::from(&Refusal::EvidenceUnavailable);
        let changed = RefusalKind::from(&Refusal::GlobalChanged);
        assert_eq!(unread, RefusalKind::EvidenceUnavailable);
        assert_eq!(changed, RefusalKind::GlobalChanged);
        assert_eq!(RefusalKind::from(&Refusal::BoundUnread { keys: Vec::new() }), unread);
        assert_eq!(RefusalKind::from(&Refusal::UniqueUnread(Default::default())), unread);
        assert_eq!(RefusalKind::from(&Refusal::GlobalChangedAt { guard: 1 }), changed);
        assert_ne!(unread, changed);
    }
}
