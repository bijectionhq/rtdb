//! The tables that an application wants, and the way there.
//!
//! [`apply`] is the whole of it: it defines what is missing, prepares the indexes that a table with rows needs first, holds and
//! renews their leases while the database builds them, and defines the table once they are whole. Every step is judged by the
//! database, so a run that stops anywhere leaves nothing to repair, and the next run goes on from what stands. Two runs of one
//! schema share their preparations, because the owner of a lease is the digest of the definition that it prepares.
use std::{collections::BTreeSet, time::Duration};

use async_trait::async_trait;
use rtdb_index::lifecycle::{SectionCoverage, StageLease};
use rtdb_typed::{
    model::{TableDef, TableName},
    query::Answer,
    read::{Described, DescribedStage, Read, StageFailure},
    submit::{Mutation, Refusal, Submit},
    view::ViewDef,
};
use rtdb_value::{
    coord::LogId,
    error::{Anomaly, Kind, NotFoundKind, Retry},
    retry_identity::{BoundedIdentity, RetryIdentity},
    scope::ScopeTagColumn,
    timestamp::Timestamp,
};

use crate::{Database, Decision, ReadRequest, Settlement, SubmitError};

mod schema_step;
use schema_step::{Next, Rest};

/// How long a lease is taken for. The database keeps an abandoned preparation for no longer.
const LEASE_MICROS: i64 = 10 * 60 * 1_000_000;
/// A lease with less left is taken again.
const RENEW_MICROS: i64 = LEASE_MICROS / 2;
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
    /// The table has another definition, and [`Database::apply_schema`] prepares nothing for this one.
    Differs,
    /// The table has another definition until these are whole. [`Database::apply_schema`] prepares them.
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
    Refused { table: TableName, refusal: Refusal },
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
/// A future that is dropped leaves preparations whose leases end by themselves.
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
            Ok(Step::Stands) => self.moved = true,
            Ok(Step::Again) => { self.moved = true; self.still.push(wanted); }
            Ok(Step::Builds) => self.still.push(wanted),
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

/// The preparations that stand beside a table.
struct Stages<'a> {
    own: Vec<&'a DescribedStage>,
    /// Another definition prepares an index on the table.
    contested: bool,
}

impl<'a> Stages<'a> {
    fn of(described: Option<&'a Described>, owner: &[u8; 32]) -> Self {
        let (own, others): (Vec<&DescribedStage>, Vec<&DescribedStage>) =
            described.into_iter().flat_map(|described| &described.staged).partition(|stage| stage.owner == owner);
        Self { own, contested: !others.is_empty() }
    }

    /// The build that no later step can finish.
    fn blocked(&self) -> Option<IndexBuild> {
        self.own.iter().find(|stage| matches!(stage.failure, Some(StageFailure::Final { .. }))).map(|stage| build(stage))
    }

    /// How long the own preparations are held for and whether they are whole, where there are any.
    fn held(&self, now: Timestamp) -> Option<(i64, bool)> {
        let end = self.own.iter().map(|stage| stage.expires_at_micros).min()?;
        Some((schema_step::left_until(end, now.0), self.own.iter().all(|stage| stage.coverage.complete())))
    }
}

async fn step<D: Database + ?Sized>(database: &D, host: &dyn SchemaHost, wanted: &TableSchema) -> Result<Step, SchemaError> {
    let table = &wanted.def.table;
    let described = describe(database, table).await?;
    let owner = wanted.def.digest()?;
    let stages = Stages::of(described.as_ref(), &owner);
    if let Some(build) = stages.blocked() { return Err(SchemaError::Blocked { table: table.clone(), build }); }
    let now = database.witnessed_time().await?;
    let held = stages.held(now);
    let standing = state(&wanted.def, &owner, described.as_ref()) == TableState::Standing;
    match schema_step::next(standing, wanted.visibility.is_some(), stages.contested, held, RENEW_MICROS) {
        Next::Nothing => Ok(Step::Stands),
        Next::Wait => Ok(Step::Builds),
        Next::Prepare => prepare(database, host, wanted, owner, now).await,
        Next::Define => define(database, host, wanted, owner, now, held).await,
    }
}

/// The change that takes a table to its definition.
fn definition(wanted: &TableSchema) -> Mutation {
    match &wanted.visibility {
        Some(visibility) => Mutation::DefineGoverned { def: wanted.def.clone(), visibility: visibility.clone() },
        None => Mutation::Define(wanted.def.clone()),
    }
}

async fn define<D: Database + ?Sized>(
    database: &D, host: &dyn SchemaHost, wanted: &TableSchema, owner: [u8; 32], now: Timestamp, held: Option<(i64, bool)>,
) -> Result<Step, SchemaError> {
    match submit(database, host, definition(wanted), now).await? {
        None => Ok(Step::Again),
        Some(Decision::Applied(_) | Decision::Validated { .. }) => Ok(Step::Stands),
        Some(Decision::Refused { refusal, .. }) => {
            if !matches!(refusal.site_and_cause().1, Refusal::IndexBuilding { .. }) {
                return Err(SchemaError::Refused { table: wanted.def.table.clone(), refusal });
            }
            if schema_step::keeps(held, RENEW_MICROS) { return Ok(Step::Builds); }
            prepare(database, host, wanted, owner, now).await
        }
    }
}

async fn prepare<D: Database + ?Sized>(
    database: &D, host: &dyn SchemaHost, wanted: &TableSchema, owner: [u8; 32], now: Timestamp,
) -> Result<Step, SchemaError> {
    let lease = StageLease { owner: owner.to_vec(), expires_at_micros: schema_step::ends_at(now.0, LEASE_MICROS) };
    match submit(database, host, Mutation::PrepareIndex { def: wanted.def.clone(), lease }, now).await? {
        None | Some(Decision::Applied(_) | Decision::Validated { .. }) => Ok(Step::Again),
        Some(Decision::Refused { refusal, .. }) => {
            // Another definition prepares an index of this name. Its lease ends, or its table is defined.
            if matches!(refusal.site_and_cause().1, Refusal::StageHeld { .. }) { return Ok(Step::Builds); }
            Err(SchemaError::Refused { table: wanted.def.table.clone(), refusal })
        }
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
        guards: Vec::new(), ops: vec![step], alternative: None, within: None, fence_lineage: None, blinding: None,
    };
    match database.submit(&request).await {
        Ok(decision) => Ok(Some(decision)),
        Err(SubmitError::NotApplied(anomaly)) => Err(anomaly.into()),
        Err(SubmitError::Forgotten(_)) => Ok(None),
        Err(SubmitError::Unknown(_)) => settle(database, host, &request).await,
    }
}

/// Asks for the fate of a step whose answer was lost, until somebody can say it.
async fn settle<D: Database + ?Sized>(database: &D, host: &dyn SchemaHost, request: &Submit) -> Result<Option<Decision>, SchemaError> {
    let mut waits = Waits::new();
    loop {
        match database.settle(request).await {
            Ok(Settlement::Decided(decision)) => return Ok(Some(decision)),
            Ok(Settlement::Excluded | Settlement::Forgotten(_)) => return Ok(None),
            Err(anomaly) => if !waits.goes_on(host, false, true).await { return Err(SchemaError::Unsettled(anomaly)); },
        }
    }
}

/// `None` where the database has no such table.
async fn describe<D: Database + ?Sized>(database: &D, table: &TableName) -> Result<Option<Described>, Anomaly> {
    let request = ReadRequest { asks: vec![rtdb_typed::query::Query::from(Read::Describe { table: table.clone() }).into()], ..Default::default() };
    let page = match database.read(&request).await {
        Ok(page) => page,
        Err(anomaly) if anomaly.kind == Kind::NotFound(NotFoundKind::Table) => return Ok(None),
        Err(anomaly) => return Err(anomaly),
    };
    match page.answers.into_iter().next().map(|answered| answered.answer) {
        Some(Answer::Described(described)) => Ok(Some(described)),
        _ => Err(crate::invalid("The database described no table")),
    }
}

fn state(wanted: &TableDef, owner: &[u8; 32], described: Option<&Described>) -> TableState {
    let Some(described) = described else { return TableState::Absent };
    match wanted.evolution(&described.def) {
        Err(reason) => TableState::Incompatible(reason),
        Ok(next) if next == described.def => TableState::Standing,
        Ok(next) => {
            let builds: Vec<IndexBuild> = described.staged.iter().filter(|stage| stage.owner == owner).map(build).collect();
            if builds.is_empty() { TableState::Differs } else { TableState::Building(builds) }
        }
    }
}

fn build(stage: &DescribedStage) -> IndexBuild {
    IndexBuild { index: stage.name.clone(), coverage: stage.coverage, failure: stage.failure.clone() }
}

/// Whether the same look or step can have an answer later. A step in doubt never comes here, and a look has no effect to doubt.
fn passes(anomaly: &Anomaly) -> bool { matches!(anomaly.kind.retry(), Retry::Later | Retry::Now) }

#[cfg(test)]
mod tests;
