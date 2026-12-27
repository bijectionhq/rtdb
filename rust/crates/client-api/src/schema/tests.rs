use std::{collections::VecDeque, sync::Mutex};

use rtdb_history::history_pin::RaisedFloor;
use rtdb_typed::{
    model::{ColumnDef, ColumnType, IndexDef, IndexKind},
    query::Query,
};
use rtdb_value::{coord::{Cut, DatabaseId, TimedCut, Version}, error::UnavailableKind, id::Iid};

use super::*;
use crate::{Answered, Feed, Follow, JoinRequest, JoinedPage, Pin, ReadPage, tests::{ID, applied, lost, wait}};

fn table() -> TableName { TableName::new("app", "notes").unwrap() }

fn def(indexes: &[&str]) -> TableDef {
    TableDef {
        table: table(), columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: indexes.iter().map(|name| IndexDef { name: (*name).into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } }).collect(),
        valid_mode: false.into(), expires: false, place_by: None, domain: None,
    }
}

fn schema(def: TableDef) -> Schema { Schema::new(vec![TableSchema { def, visibility: None }]).unwrap() }

fn labelled(def: TableDef) -> Schema {
    Schema::new(vec![TableSchema { def, visibility: Some(ScopeTagColumn { column: "label".into() }) }]).unwrap()
}

/// How a call goes wrong on its way.
#[derive(Clone, Copy, PartialEq)]
enum Loss { Request, Answer }

#[derive(Default)]
struct Stored {
    now: i64,
    def: Option<TableDef>,
    label: Option<String>,
    staged: Vec<DescribedStage>,
    /// How many pauses a new build takes.
    builds: u64,
    fails: Option<StageFailure>,
    losses: VecDeque<Option<Loss>>,
    /// The calls that settle a step fail this many times.
    unsettled: u32,
    decided: Vec<(RetryIdentity, Decision)>,
    asked: Vec<&'static str>,
    drawn: u8,
}

/// One table that follows the rules of a definition and of its preparations.
struct Model(Mutex<Stored>);

impl Model {
    fn new(stored: Stored) -> Self { Self(Mutex::new(stored)) }

    fn asked(&self) -> Vec<&'static str> { self.0.lock().unwrap().asked.clone() }
}

fn refused(refusal: Refusal) -> Decision { Decision::Refused { refusal, recorded: false, receipt: None } }

impl Stored {
    fn decide(&mut self, op: &Mutation) -> Decision {
        let now = self.now;
        self.staged.retain(|stage| stage.expires_at_micros > now);
        let (def, label) = match op {
            Mutation::Define(def) => (def, None),
            Mutation::DefineGoverned { def, visibility } => (def, Some(visibility.column.clone())),
            Mutation::PrepareIndex { def, lease } => {
                self.asked.push("prepare");
                if let Some(other) = self.staged.iter().find(|stage| stage.owner != lease.owner) {
                    return refused(Refusal::StageHeld { mutation: 0, owner: other.owner.clone() });
                }
                let current = self.def.clone().unwrap();
                let held = std::mem::take(&mut self.staged);
                self.staged = def.indexes.iter().filter(|index| current.index(&index.name).is_none()).map(|index| DescribedStage {
                    name: index.name.clone(), identity: [0; 32], owner: lease.owner.clone(), expires_at_micros: lease.expires_at_micros,
                    coverage: held.iter().find(|stage| stage.name == index.name).map_or(
                        SectionCoverage { held: 0, missing: self.builds, owners: 1 }, |stage| stage.coverage,
                    ),
                    failure: self.fails.clone(),
                }).collect();
                return Decision::of(Ok(applied())).unwrap();
            }
            other => panic!("{other:?}"),
        };
        self.asked.push("define");
        if let Some(current) = &self.def {
            for index in def.indexes.iter().filter(|index| current.index(&index.name).is_none()) {
                let coverage = self.staged.iter().find(|stage| stage.name == index.name)
                    .map_or(SectionCoverage { held: 0, missing: 1, owners: 1 }, |stage| stage.coverage);
                if !coverage.complete() { return refused(Refusal::IndexBuilding { mutation: 0, coverage }); }
            }
            if def.evolution(current).is_err() { return refused(Refusal::IncompatibleDefinition { mutation: 0, table: table() }); }
        }
        self.def = Some(def.clone());
        self.label = label.or(self.label.take());
        self.staged.clear();
        Decision::of(Ok(applied())).unwrap()
    }
}

#[async_trait]
impl Database for Model {
    fn id(&self) -> DatabaseId { ID }

    async fn submit(&self, request: &Submit) -> Result<Decision, SubmitError> {
        let mut stored = self.0.lock().unwrap();
        let loss = stored.losses.pop_front().flatten();
        if loss == Some(Loss::Request) { return Err(SubmitError::Unknown(lost())); }
        let decision = stored.decide(&request.ops[0]);
        stored.decided.push((request.retry_key, decision.clone()));
        if loss == Some(Loss::Answer) { Err(SubmitError::Unknown(lost())) } else { Ok(decision) }
    }

    async fn settle(&self, request: &Submit) -> Result<Settlement, Anomaly> {
        let mut stored = self.0.lock().unwrap();
        stored.asked.push("settle");
        if stored.unsettled > 0 { stored.unsettled -= 1; return Err(lost()); }
        Ok(stored.decided.iter().find(|(key, _)| *key == request.retry_key)
            .map_or(Settlement::Excluded, |(_, decision)| Settlement::Decided(decision.clone())))
    }

    async fn query_join(&self, _: &JoinRequest) -> Result<JoinedPage, Anomaly> { unimplemented!() }

    async fn read(&self, request: &ReadRequest) -> Result<ReadPage, Anomaly> {
        let stored = self.0.lock().unwrap();
        assert_eq!(request.asks[0].query, Query::from(Read::Describe { table: table() }));
        let Some(def) = stored.def.clone() else {
            return Err(Anomaly::from_code(Kind::NotFound(NotFoundKind::Table).code(), "no table"));
        };
        let described = Described {
            def: def.clone(), uncovered_fields: Default::default(), added: Default::default(),
            staged: stored.staged.iter().filter(|stage| stage.expires_at_micros > stored.now).cloned().collect(),
        };
        Ok(ReadPage {
            cut: TimedCut { basis: Cut::new(ID, 1), system_time: Timestamp(stored.now) }, order_time: None, epochs: None, verified: None,
            answers: vec![Answered { def: def.into(), answer: Answer::Described(described), observation: None }],
        })
    }

    async fn witnessed_time(&self) -> Result<Timestamp, Anomaly> { Ok(Timestamp(self.0.lock().unwrap().now)) }
    async fn apply_schema(&self, schema: &Schema) -> Result<SchemaStatus, SchemaError> { apply(self, self, schema).await }
    async fn changes(&self, _: &Follow) -> Result<Feed, Anomaly> { unimplemented!() }
    async fn pin(&self, _: Pin) -> Result<TimedCut, Anomaly> { unimplemented!() }
    async fn unpin(&self, _: u64) -> Result<(), Anomaly> { unimplemented!() }
    async fn retained_floor(&self) -> Result<Version, Anomaly> { unimplemented!() }
    async fn raise_floor(&self, _: Version) -> Result<RaisedFloor<TimedCut>, Anomaly> { unimplemented!() }
}

#[async_trait]
impl SchemaHost for Model {
    fn draw(&self) -> Result<[u8; 16], Anomaly> {
        let mut stored = self.0.lock().unwrap();
        stored.drawn += 1;
        Ok([stored.drawn; 16])
    }

    /// Each pause builds one section, and takes a minute of the database.
    async fn pause(&self, _: Awaited, _: Duration) -> bool {
        let mut stored = self.0.lock().unwrap();
        stored.now += 60_000_000;
        for stage in &mut stored.staged { stage.coverage.missing = stage.coverage.missing.saturating_sub(1); }
        true
    }
}

fn stage(owner: &[u8], missing: u64, expires_at_micros: i64) -> DescribedStage {
    DescribedStage {
        name: "by_text".into(), identity: [0; 32], owner: owner.to_vec(), expires_at_micros,
        coverage: SectionCoverage { held: 0, missing, owners: 1 }, failure: None,
    }
}

#[test]
fn a_missing_table_is_defined_once() {
    let model = Model::new(Stored::default());
    let wanted = schema(def(&["by_text"]));
    assert_eq!(wait(model.schema_status(&wanted)).unwrap().tables, vec![(table(), TableState::Absent)]);
    assert!(wait(model.apply_schema(&wanted)).unwrap().stands());
    assert!(wait(model.apply_schema(&wanted)).unwrap().stands());
    assert_eq!(model.asked(), ["define"]);
    assert!(wait(model.schema_status(&wanted)).unwrap().stands());
}

#[test]
fn an_index_is_prepared_held_and_then_defined() {
    let model = Model::new(Stored { def: Some(def(&[])), builds: 8, ..Stored::default() });
    assert!(wait(model.apply_schema(&schema(def(&["by_text"])))).unwrap().stands());
    // Eight minutes of building under a lease of ten, which is taken again when less than five are left.
    assert_eq!(model.asked(), ["define", "prepare", "prepare", "define"]);
}

#[test]
fn a_second_run_goes_on_with_the_preparation_of_the_first() {
    let wanted = def(&["by_text"]);
    let owner = wanted.digest().unwrap();
    let model = Model::new(Stored { def: Some(def(&[])), staged: vec![stage(&owner, 2, LEASE_MICROS)], ..Stored::default() });
    let status = wait(model.schema_status(&schema(wanted.clone()))).unwrap();
    assert!(matches!(&status.tables[0].1, TableState::Building(builds) if builds[0].coverage.missing == 2));
    assert!(wait(model.apply_schema(&schema(wanted))).unwrap().stands());
    assert_eq!(model.asked(), ["define"]);
}

#[test]
fn the_preparation_of_another_definition_is_waited_for() {
    let model = Model::new(Stored { def: Some(def(&[])), staged: vec![stage(b"other", 100, 150_000_000)], ..Stored::default() });
    let wanted = schema(def(&["by_text"]));
    assert_eq!(wait(model.schema_status(&wanted)).unwrap().tables[0].1, TableState::Differs);
    assert!(wait(model.apply_schema(&wanted)).unwrap().stands());
}

#[test]
fn a_label_is_not_called_applied_while_another_preparation_holds_it_back() {
    let model = Model::new(Stored { def: Some(def(&[])), staged: vec![stage(b"other", 100, 150_000_000)], ..Stored::default() });
    assert!(wait(model.apply_schema(&labelled(def(&[])))).unwrap().stands());
    let stored = model.0.lock().unwrap();
    assert_eq!(stored.label.as_deref(), Some("label"));
    assert!(stored.now >= 150_000_000);
}

#[test]
fn a_lost_answer_is_settled_and_not_asked_for_twice() {
    for (loss, asked) in [(Loss::Answer, vec!["define", "settle"]), (Loss::Request, vec!["settle", "define"])] {
        let model = Model::new(Stored { losses: [Some(loss)].into(), ..Stored::default() });
        assert!(wait(model.apply_schema(&schema(def(&[])))).unwrap().stands());
        assert_eq!(model.asked(), asked);
    }
}

#[test]
fn a_step_that_nobody_can_settle_is_told() {
    let model = Model::new(Stored { losses: [Some(Loss::Request)].into(), unsettled: LOST_CALLS, ..Stored::default() });
    assert_eq!(wait(model.apply_schema(&schema(def(&[])))), Err(SchemaError::Unsettled(lost())));
    assert_eq!(model.asked(), vec!["settle"; LOST_CALLS as usize]);
}

#[test]
fn a_row_that_no_build_takes_ends_the_run() {
    let failure = StageFailure::Final { code: "rtdb/test".into(), row: Iid([7; 16]) };
    let model = Model::new(Stored { def: Some(def(&[])), builds: 1, fails: Some(failure.clone()), ..Stored::default() });
    match wait(model.apply_schema(&schema(def(&["by_text"])))) {
        Err(SchemaError::Blocked { build, .. }) => assert_eq!((build.index.as_str(), build.failure), ("by_text", Some(failure))),
        other => panic!("{other:?}"),
    }
}

#[test]
fn a_change_that_would_discard_values_is_refused() {
    let mut without = def(&[]);
    without.columns.clear();
    let model = Model::new(Stored { def: Some(def(&[])), ..Stored::default() });
    assert!(matches!(wait(model.schema_status(&schema(without.clone()))).unwrap().tables[0].1, TableState::Incompatible(_)));
    assert!(matches!(wait(model.apply_schema(&schema(without))),
        Err(SchemaError::Refused { refusal: Refusal::IncompatibleDefinition { .. }, .. })));
}

#[test]
fn a_schema_names_a_table_once() {
    let twice = [def(&[]), def(&["by_text"])].map(|def| TableSchema { def, visibility: None });
    assert_eq!(Schema::new(twice.into()).unwrap_err().kind, Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid));
}

#[test]
fn only_a_failure_that_ends_is_waited_out() {
    assert!(passes(&Anomaly::from_code(Kind::Unavailable(UnavailableKind::Unavailable).code(), "lost")));
    assert!(!passes(&Anomaly::from_code(Kind::Incorrect(rtdb_value::error::IncorrectKind::Invalid).code(), "wrong")));
}
