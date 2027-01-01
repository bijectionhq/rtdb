//! Submit the desired schema once and observe the database's autonomous builds.
use rtdb_value::error::public;
use std::{collections::BTreeSet, time::Duration};

use async_trait::async_trait;
use rtdb_index::lifecycle::SectionCoverage;
use rtdb_schema::model::{TableDef, TableName};
use rtdb_read::{query::Answer, read::{Described, DescribedStage, Read, StageFailure}, view::ViewDef};
use rtdb_submit::submit::{Mutation, Refusal, Submit};
use {rtdb_storage_encoding::coord::LogId, rtdb_value::{error::{Anomaly, Retry}, timestamp::Timestamp}, rtdb_domain::{retry_identity::{BoundedIdentity, RetryIdentity}, scope::ScopeTagColumn}};

use crate::{Database, Decision, ReadRequest, RetryKey, Settlement, SubmitError};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod schema_step;
use schema_step::Rest;

/// How long the answer of one step may be asked for.
const KEY_MICROS: i64 = 60 * 60 * 1_000_000;
const FIRST_PAUSE_MILLIS: u64 = 100;
const LAST_PAUSE_MILLIS: u64 = 5_000;
/// So many calls in a row may fail without an answer.
const LOST_CALLS: u32 = 8;

/// One table as it should stand.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct TableSchema {
    pub def: TableDef,
    /// The column that labels each row for the scope of its readers. `None` leaves the one that the table has.
    pub visibility: Option<ScopeTagColumn>,
}

impl TableSchema {
    /// Build a routed write from the declared primary key.
    pub fn put(&self, columns: std::collections::BTreeMap<String, rtdb_schema::model::Value>) -> Result<Mutation, Anomaly> {
        let row = rtdb_submit::submit::PutRow::from_columns(&self.def, columns).map_err(|detail| crate::invalid(&detail))?;
        Ok(Mutation::Put { table: self.def.table.clone(), row })
    }

    /// The table that also keeps `views`. Each takes the name of an index, and a name that is taken is refused.
    pub fn with_views(mut self, views: &[ViewDef]) -> Result<Self, Anomaly> {
        for view in views {
            view.check()?;
            if self.def.index(&view.name).is_some() {
                return Err(crate::invalid(&format!("Table {} has two indexes {}", self.def.table, view.name)));
            }
            self.def.indexes.push(view.index());
        }
        Ok(self)
    }
}

/// The tables that an application wants. It says nothing of any other table, and drops none.
///
/// A table is taken to its definition here, and not merged with it: an index that the definition leaves out goes away. A change
/// that would discard or reinterpret stored values is refused.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct Schema(Vec<TableSchema>);

impl Schema {
    /// Refuses two definitions of one table, because neither could stand.
    pub fn new(tables: Vec<TableSchema>) -> Result<Self, Anomaly> {
        let names: BTreeSet<&TableName> = tables.iter().map(|wanted| &wanted.def.table).collect();
        if !schema_step::is_each_once(names.len(), tables.len()) { return Err(crate::invalid("The schema defines a table twice")); }
        Ok(Self(tables))
    }

    pub fn tables(&self) -> &[TableSchema] { &self.0 }
}

/// One index that is being built beside the table.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct IndexBuild {
    pub index: String,
    pub coverage: SectionCoverage,
    pub failure: Option<StageFailure>,
}

#[derive(Clone, Debug, Eq, PartialEq)]
pub enum TableState {
    /// The table stands as it is wanted. Whether its rows have the wanted label column is not told.
    Standing,
    Absent,
    /// The table has another definition, with no matching build.
    Differs,
    /// The table has another definition until these are whole. Maintenance builds them.
    Building(Vec<IndexBuild>),
    /// The wanted definition would discard or reinterpret stored values of the one that stands.
    Incompatible(String),
}

/// One state for each table of the schema, in its order. Each was read at a cut of its own.
#[derive(Clone, Debug, Default, Eq, PartialEq)]
pub struct SchemaStatus {
    pub tables: Vec<(TableName, TableState)>,
}

impl SchemaStatus {
    pub fn stands(&self) -> bool { self.tables.iter().all(|(_, state)| *state == TableState::Standing) }
}

/// Why a schema does not stand. What was applied before stays, and the same call goes on from there.
#[derive(Clone, Debug, PartialEq)]
pub enum SchemaError {
    /// The database refused a step for good.
    Refused { table: TableName, refusal: crate::Rejection },
    /// The build of an index meets a row that no build takes. It goes on once that row is changed or gone.
    Blocked { table: TableName, build: IndexBuild },
    /// This host builds nothing beside its calls, and the table still waits for a build.
    Unbuilt { table: TableName },
    /// The database gave no answer for too long.
    Database(Anomaly),
    /// Nobody could say what became of a step, and it can still be applied for up to an hour. Apply the schema again before
    /// another one, so that the late step finds nothing to change.
    Unsettled(Anomaly),
}

impl std::fmt::Display for SchemaError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused { table, refusal } => write!(formatter, "the definition of {table} was refused: {refusal:?}"),
            Self::Blocked { table, build } => write!(formatter, "index {} of {table} cannot be built over a stored row", build.index),
            Self::Unbuilt { table } => write!(formatter, "{table} waits for an index that nothing builds here"),
            Self::Database(anomaly) | Self::Unsettled(anomaly) => anomaly.fmt(formatter),
        }
    }
}

impl std::error::Error for SchemaError {}

impl From<Anomaly> for SchemaError {
    fn from(anomaly: Anomaly) -> Self { Self::Database(anomaly) }
}

/// What a run waits for.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Awaited {
    Build,
    /// A database that did not answer.
    Answer,
}

/// What an implementation of [`Database`] brings to [`apply`]. An application calls [`Database::apply_schema`] instead.
#[async_trait]
pub trait SchemaHost: Send + Sync {
    /// Names one step. No two draws are equal.
    fn draw(&self) -> Result<[u8; 16], Anomaly>;

    /// Waits, and returns `false` where waiting changes nothing.
    async fn pause(&self, awaited: Awaited, pause: Duration) -> bool;
}

/// Reads the state of every table of `schema`. It changes nothing.
pub async fn status<D: Database + ?Sized>(database: &D, schema: &Schema) -> Result<SchemaStatus, Anomaly> {
    let mut tables = Vec::with_capacity(schema.0.len());
    for wanted in &schema.0 {
        let state = state(&wanted.def, &wanted.def.digest()?, describe(database, &wanted.def.table).await?.as_ref());
        tables.push((wanted.def.table.clone(), state));
    }
    Ok(SchemaStatus { tables })
}

/// Takes every table of `schema` to its definition, and returns once all of them stand.
///
/// Dropping the future does not interrupt an admitted build.
pub async fn apply<D: Database + ?Sized>(database: &D, host: &dyn SchemaHost, schema: &Schema) -> Result<SchemaStatus, SchemaError> {
    let mut waiting: Vec<&TableSchema> = schema.0.iter().collect();
    let mut waits = Waits::new();
    loop {
        let round = round(database, host, waiting).await?;
        waiting = round.still;
        let Some(first) = waiting.first() else { break };
        if !waits.goes_on(host, round.moved, round.unanswered.is_some()).await {
            return Err(round.unanswered.map_or_else(|| SchemaError::Unbuilt { table: first.def.table.clone() }, SchemaError::Database));
        }
    }
    Ok(SchemaStatus { tables: schema.0.iter().map(|wanted| (wanted.def.table.clone(), TableState::Standing)).collect() })
}

/// What one round came to. Every table takes its step in each round, so their builds go on side by side.
#[derive(Default)]
struct Round<'a> {
    /// The tables that do not stand yet.
    still: Vec<&'a TableSchema>,
    moved: bool,
    unanswered: Option<Anomaly>,
}

async fn round<'a, D: Database + ?Sized>(
    database: &D, host: &dyn SchemaHost, waiting: Vec<&'a TableSchema>,
) -> Result<Round<'a>, SchemaError> {
    let mut round = Round::default();
    for wanted in waiting { round.take(wanted, step(database, host, wanted).await)?; }
    Ok(round)
}

impl<'a> Round<'a> {
    fn take(&mut self, wanted: &'a TableSchema, came: Result<Step, SchemaError>) -> Result<(), SchemaError> {
        match came {
            Ok(step) => {
                self.moved |= step != Step::Builds;
                if step != Step::Stands { self.still.push(wanted); }
            }
            Err(SchemaError::Database(anomaly)) if passes(&anomaly) => { self.unanswered = Some(anomaly); self.still.push(wanted); }
            Err(error) => return Err(error),
        }
        Ok(())
    }
}

/// How long the next pause is, and how many calls in a row had no answer.
struct Waits {
    pause_millis: u64,
    lost: u32,
}

impl Waits {
    fn new() -> Self { Self { pause_millis: FIRST_PAUSE_MILLIS, lost: 0 } }

    /// Waits as long as the last round asks for. `false` once waiting changes nothing.
    async fn goes_on(&mut self, host: &dyn SchemaHost, moved: bool, unanswered: bool) -> bool {
        self.lost = schema_step::missed(self.lost, unanswered);
        if moved { self.pause_millis = FIRST_PAUSE_MILLIS; }
        match schema_step::rest(moved, unanswered, self.lost, LOST_CALLS) {
            Rest::Skip => return true,
            Rest::GiveUp => return false,
            Rest::Pause => {}
        }
        self.pause(host, unanswered).await
    }

    async fn wait_for_answer(&mut self, host: &dyn SchemaHost, anomaly: Anomaly) -> Result<(), SchemaError> {
        if self.goes_on(host, false, true).await { Ok(()) } else { Err(SchemaError::Unsettled(anomaly)) }
    }

    async fn pause(&mut self, host: &dyn SchemaHost, unanswered: bool) -> bool {
        let awaited = if unanswered { Awaited::Answer } else { Awaited::Build };
        let waited = host.pause(awaited, Duration::from_millis(self.pause_millis)).await;
        self.pause_millis = schema_step::longer(self.pause_millis, LAST_PAUSE_MILLIS);
        waited
    }
}

/// What one step of a table came to.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum Step {
    Stands,
    /// The database changed, so the next step can be taken now.
    Again,
    Builds,
}

async fn step<D: Database + ?Sized>(database: &D, host: &dyn SchemaHost, wanted: &TableSchema) -> Result<Step, SchemaError> {
    let table = &wanted.def.table;
    let described = describe(database, table).await?;
    match state(&wanted.def, &wanted.def.digest()?, described.as_ref()) {
        TableState::Standing if wanted.visibility.is_none() => return Ok(Step::Stands),
        TableState::Building(builds) => return build_progress(table, builds),
        _ => {}
    }
    submit_definition(database, host, wanted).await
}

async fn submit_definition<D: Database + ?Sized>(database: &D, host: &dyn SchemaHost, wanted: &TableSchema) -> Result<Step, SchemaError> {
    let table = &wanted.def.table;
    let now = database.witnessed_time().await?;
    match submit(database, host, definition(wanted), now).await? {
        None => Ok(Step::Again),
        Some(Decision::Applied(_) | Decision::Validated { .. }) => {
            let after = describe(database, table).await?;
            Ok(if state(&wanted.def, &wanted.def.digest()?, after.as_ref()) == TableState::Standing {
                Step::Stands
            } else { Step::Again })
        }
        Some(Decision::Refused { refusal, .. }) => Err(SchemaError::Refused { table: table.clone(), refusal }),
    }
}

fn build_progress(table: &TableName, builds: Vec<IndexBuild>) -> Result<Step, SchemaError> {
    let blocked = builds.into_iter().find_map(|build| {
        let severity = StageFailure::severity(build.failure.as_ref());
        rtdb_read::read::read_step::stage_blocker_step(severity, build)
    });
    match blocked {
        Some(build) => Err(SchemaError::Blocked { table: table.clone(), build }),
        None => Ok(Step::Builds),
    }
}

/// The change that takes a table to its definition.
fn definition(wanted: &TableSchema) -> Mutation {
    match &wanted.visibility {
        Some(visibility) => Mutation::DefineGoverned { def: wanted.def.clone(), visibility: visibility.clone() },
        None => Mutation::Define(wanted.def.clone()),
    }
}

/// Submits one step under a key of its own. `None` says that the step was not applied and never will be, or that nobody can say
/// any more, so the caller looks again. A step whose answer was lost is settled before another one is taken.
async fn submit<D: Database + ?Sized>(
    database: &D, host: &dyn SchemaHost, step: Mutation, now: Timestamp,
) -> Result<Option<Decision>, SchemaError> {
    let request = Submit {
        database_id: LogId::of(database.id()).bytes(),
        retry_key: RetryIdentity::from(BoundedIdentity::minted(Timestamp(schema_step::ends_at(now.0, KEY_MICROS)), host.draw()?)?),
        guards: Vec::new(), ops: vec![step], within: None, blinding: None,
    };
    settle_definition(database, host, RetryKey::new(request)).await
}

async fn settle_definition<D: Database + ?Sized>(
    database: &D, host: &dyn SchemaHost, mut key: RetryKey,
) -> Result<Option<Decision>, SchemaError> {
    let mut waits = Waits::new();
    loop {
        match database.submit_settled(&mut key).await {
            Ok(Settlement::Decided(decision)) => return Ok(Some(decision)),
            Ok(Settlement::Excluded | Settlement::Forgotten(_)) | Err(SubmitError::Forgotten(_)) => return Ok(None),
            Err(SubmitError::NotApplied(anomaly)) => return Err(anomaly.into()),
            Err(SubmitError::Unknown(anomaly)) => waits.wait_for_answer(host, anomaly).await?,
        }
    }
}

/// `None` where the database has no such table.
async fn describe<D: Database + ?Sized>(database: &D, table: &TableName) -> Result<Option<Described>, Anomaly> {
    let request = ReadRequest { asks: vec![rtdb_read::query::Query::from(Read::Describe { table: table.clone() }).into()], ..Default::default() };
    let page = match database.read(&request).await {
        Ok(page) => page,
        Err(anomaly) if anomaly.has_detail(public::TABLE) => return Ok(None),
        Err(anomaly) => return Err(anomaly),
    };
    described_answer(page)
}

fn described_answer(page: crate::ReadPage) -> Result<Option<Described>, Anomaly> {
    match page.answers.into_iter().next().map(|answered| answered.answer) {
        Some(Answer::Described(described)) => Ok(Some(described)),
        _ => Err(crate::invalid("The database described no table")),
    }
}

fn state(wanted: &TableDef, digest: &[u8; 32], described: Option<&Described>) -> TableState {
    let Some(described) = described else { return TableState::Absent };
    match wanted.evolution(&described.def) {
        Err(reason) => TableState::Incompatible(reason),
        Ok(next) if schema_step::standing(next == described.def, described.staged.len()) => TableState::Standing,
        Ok(_) => pending_builds(described, digest),
    }
}

fn pending_builds(described: &Described, digest: &[u8; 32]) -> TableState {
    let builds: Vec<IndexBuild> = described.staged.iter().filter(|stage| &stage.definition_digest == digest).map(build).collect();
    if builds.is_empty() {
        TableState::Differs
    } else {
        TableState::Building(builds)
    }
}

fn build(stage: &DescribedStage) -> IndexBuild {
    IndexBuild { index: stage.name.clone(), coverage: stage.coverage, failure: stage.failure.clone() }
}

/// Whether the same look or step can have an answer later. A step in doubt never comes here, and a look has no effect to doubt.
fn passes(anomaly: &Anomaly) -> bool { matches!(anomaly.kind.retry(), Retry::Later | Retry::Now) }

#[cfg(test)]
mod tests;
