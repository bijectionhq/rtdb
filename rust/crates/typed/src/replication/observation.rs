//! Owner-side observations of place-governed tables at an admitted database cut.
//! A capture and its erasure guard must remain live through release.
use std::collections::{BTreeMap, BTreeSet};
use bincode::Options;
use rtdb_history::archive::{Digest, Refusal, RowKey, Relation, SourceTip};
use rtdb_value::{coord::TimedCut, labels::{LabelScope, ReaderScope}, unit_digest::UnitDigest};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use crate::{
    filter::{Column, Filter, Keyset, Predicate, ValidSelect},
    model::{Row as TypedRow, TableDef, TableName, ValidMode, Value},
    query::{Projection, Query, Shape},
};
use super::{Continuation, Frontier};

const MAX_BYTES: usize = 256 << 20;
fn codec() -> impl Options {
    bincode::DefaultOptions::new().with_fixint_encoding().with_limit(MAX_BYTES as u64).reject_trailing_bytes()
}

/// Storage facts from exactly one admitted observation. Missing history may
/// only be reported as absence when collected. Read errors must propagate.
pub trait Capture: Sync {
    fn frontier(&self) -> Frontier;
    fn closed(&self, dependencies: &BTreeSet<Digest>) -> Result<BTreeSet<Digest>, Refusal>;
    fn ancestry(&self, position: u64) -> impl Future<Output = Result<Option<Digest>, Refusal>> + Send;
    fn stamp(&self, position: u64) -> impl Future<Output = Result<TimedCut, Refusal>> + Send;
    fn describe(&self, table: &TableName, position: u64) -> impl Future<Output = Result<TableDef, Refusal>> + Send;
    fn read(&self, position: u64, query: Query, scope: &ReaderScope)
        -> impl Future<Output = Result<(Vec<TypedRow>, Option<Keyset>), Refusal>> + Send;
    fn changed_addresses(&self, _table: &TableName, _place: &[u8], _position: u64)
        -> Option<BTreeSet<Vec<u8>>> { None }
}

pub fn relation(table: &TableName, place: &[u8]) -> Relation {
    Relation { table: table.to_string(), place: place.to_vec() }
}

pub fn unit_id(unit: &[u8]) -> [u8; 32] { UnitDigest::of(unit).0 }

#[derive(Serialize, Deserialize)]
pub struct Record {
    pub key: RowKey,
    pub bytes: Vec<u8>,
}

pub fn decode_record(bytes: &[u8]) -> Result<(TableName, TypedRow), Refusal> {
    codec().deserialize(bytes).map_err(|_| Refusal::Corrupt)
}

pub fn decode(bytes: &[u8]) -> Result<TypedRow, Refusal> {
    decode_record(bytes).map(|(_, row)| row)
}

#[derive(Serialize, Deserialize)]
pub struct Baseline {
    pub records: Vec<Record>,
    pub schema: Vec<TableDef>,
}

#[derive(Serialize, Deserialize)]
pub enum Edit {
    Put { before: Option<Record>, after: Record },
    Remove(Record),
}

impl Edit {
    pub fn images(&self) -> (Option<&Record>, Option<&Record>) {
        match self {
            Self::Put { before, after } => (before.as_ref(), Some(after)),
            Self::Remove(row) => (Some(row), None),
        }
    }
}

#[derive(Serialize, Deserialize)]
pub struct Turn {
    pub position: u64,
    pub timestamp_us: u64,
    /// Complete replacement catalog at this position, when it changed.
    pub schema: Option<Vec<TableDef>>,
    pub edits: Vec<Edit>,
}

type Rows = BTreeMap<RowKey, Vec<u8>>;

fn charge(remaining: &mut usize, amount: usize) -> Result<(), Refusal> {
    *remaining = remaining.checked_sub(amount).ok_or(Refusal::TooLarge)?;
    Ok(())
}

fn name(relation: &Relation) -> Result<TableName, Refusal> {
    let table = TableName::try_from(relation.table.clone()).map_err(|_| Refusal::InvalidHistory)?;
    if relation.place.is_empty() || table.schema != "app" { return Err(Refusal::InvalidHistory); }
    Ok(table)
}

async fn catalog(
    db: &impl Capture, relations: &[Relation], at: u64, mut limit: usize,
) -> Result<Vec<TableDef>, Refusal> {
    let mut schema = BTreeMap::new();
    for relation in relations {
        let table = name(relation)?;
        if schema.contains_key(&table) { continue; }
        let def = db.describe(&table, at).await?;
        // Instant series use their own change algebra. A wall clock expiry
        // does not require an edit and cannot use this address stream.
        if def.valid_mode == ValidMode::Instant || def.expires { return Err(Refusal::InvalidHistory); }
        charge(&mut limit, codec().serialized_size(&def).map_err(|_| Refusal::TooLarge)? as usize)?;
        schema.insert(table, def);
    }
    Ok(schema.into_values().collect())
}

async fn tip(
    db: &impl Capture, relations: &[Relation], position: u64, schema: &[TableDef], dependencies: BTreeSet<[u8; 32]>,
) -> Result<SourceTip, Refusal> {
    let cut = db.stamp(position).await?;
    let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
    let database = cut.basis.database_id();
    let incarnation = db.frontier().incarnation;
    let writer = db.frontier().writer;
    let mut hash = Sha256::new_with_prefix(b"rtdb/transition/basis/v4\0");
    hash.update(writer);
    let ancestry = db.ancestry(position).await?.ok_or(Refusal::OutsideArchive)?;
    hash.update(ancestry);
    hash.update(codec().serialize(&(database, incarnation, relations, position, timestamp_us, schema))
        .map_err(|_| Refusal::TooLarge)?);
    for unit in &dependencies { hash.update(unit); }
    Ok(SourceTip { writer, database, incarnation, ancestry, dependencies, relations: relations.to_vec(), position, timestamp_us, digest: hash.finalize().into() })
}

async fn selected(
    db: &impl Capture, relation: &Relation, position: u64, ids: Option<&BTreeSet<Vec<u8>>>, remaining: &mut usize,
) -> Result<Rows, Refusal> {
    let table = name(relation)?;
    let place = &relation.place;
    let predicate = Predicate {
        table: table.clone(), places: BTreeSet::from([place.clone()]), families: BTreeSet::new(),
        valid: ValidSelect::All,
        filter: ids.map(|ids| Filter::In { column: Column::Id, values: ids.iter().cloned().map(Value::Id).collect() }),
    };
    let mut rows = Rows::new();
    let scope = ReaderScope::scoped(LabelScope { read: predicate.places.clone(), write: BTreeSet::new() });
    let mut after: Option<Keyset> = None;
    loop {
        let shape = Shape::Rows { project: Projection::All, order: vec![], limit: 256, after: after.clone() };
        let request = Query { predicate: predicate.clone(), shape, staged: Default::default(), section_after: None };
        let (page, resume) = db.read(position, request, &scope).await?;
        if resume.is_some() && (page.is_empty() || resume == after) { return Err(Refusal::InvalidHistory); }
        for row in page {
            if &row.place != place || ids.is_some_and(|ids| !ids.contains(&row.id)) { return Err(Refusal::InvalidHistory); }
            let address = codec().serialize(&(&table, &row.place, &row.id, row.valid.from)).map_err(|_| Refusal::TooLarge)?;
            let key = Sha256::digest(address).into();
            let bytes = codec().serialize(&(&table, &row)).map_err(|_| Refusal::TooLarge)?;
            charge(remaining, 64)?;
            charge(remaining, bytes.len())?;
            if rows.insert(key, bytes).is_some() { return Err(Refusal::InvalidHistory); }
        }
        if resume.is_none() { break; }
        after = resume;
    }
    Ok(rows)
}


/// A private custody request. A resumed observation targets the head by
/// default. A budget retry may explicitly ask for a smaller exact prefix.
#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Request {
    Baseline { relations: Vec<Relation>, dependencies: BTreeSet<Digest> },
    Resume { prior: SourceTip, through: Option<u64> },
    Reconcile { prior: SourceTip },
}

pub type Advancement = Continuation<SourceTip, (SourceTip, Vec<Turn>)>;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub enum Observation {
    Baseline { tip: SourceTip, baseline: Baseline },
    Resumed(Advancement),
    Reconciled { position: u64, closed: BTreeSet<Digest> },
}

pub const MAX_WIRE_BYTES: usize = 2 << 20;

/// Stop serialization at the wire bound, including JSON byte expansion.
pub fn encode(value: &impl Serialize) -> Result<Vec<u8>, Refusal> {
    let mut bytes = vec![0; MAX_WIRE_BYTES];
    let mut out = bytes.as_mut_slice();
    serde_json::to_writer(&mut out, value).map_err(|_| Refusal::TooLarge)?;
    let len = MAX_WIRE_BYTES - out.len();
    bytes.truncate(len);
    Ok(bytes)
}

pub fn from_wire<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Refusal> {
    if bytes.len() > MAX_WIRE_BYTES { return Err(Refusal::TooLarge); }
    serde_json::from_slice(bytes).map_err(|_| Refusal::Corrupt)
}

impl Request {
    pub async fn execute(self, db: &impl Capture, bytes: usize, turns: u64) -> Result<Observation, Refusal> {
        let bytes = bytes.min(MAX_BYTES);
        let frontier = db.frontier();
        if frontier.floor > frontier.head { return Err(Refusal::OutsideArchive); }
        match self {
            Self::Baseline { relations, dependencies } => {
                let (tip, baseline) = baseline_tracking(db, relations, dependencies, bytes).await?;
                Ok(Observation::Baseline { tip, baseline })
            }
            Self::Resume { prior, through } => {
                let result = resume(db, &prior, through.unwrap_or(frontier.head), bytes, turns.min(4096)).await?;
                Ok(Observation::Resumed(result))
            }
            Self::Reconcile { prior } => {
                if !frontier.owns(&prior) { return Err(Refusal::InvalidHistory); }
                let ancestry = if prior.position >= frontier.floor {
                    db.ancestry(prior.position).await?
                } else { None };
                let closed = db.closed(&prior.dependencies)?;
                let closed = frontier.reconcile(&prior, |_| ancestry, || closed)?;
                Ok(Observation::Reconciled { position: frontier.head, closed })
            }
        }
    }
}

/// A subscriber can still hold units it saw in earlier cuts, even for
/// rows deleted before the replacement population was sampled.
pub async fn baseline_tracking(
    db: &impl Capture, mut relations: Vec<Relation>, mut dependencies: BTreeSet<Digest>, budget: usize,
) -> Result<(SourceTip, Baseline), Refusal> {
    if dependencies.len() > MAX_BYTES / 32 { return Err(Refusal::TooLarge); }
    relations.sort();
    if !(1..=256).contains(&relations.len()) || relations.windows(2).any(|p| matches!(p, [left, right] if left == right)) {
        return Err(Refusal::InvalidHistory);
    }
    let position = db.frontier().head;
    let budget = budget.min(MAX_BYTES);
    let schema = catalog(db, &relations, position, budget).await?;
    let mut remaining = budget;
    charge(&mut remaining, codec().serialized_size(&schema).map_err(|_| Refusal::TooLarge)? as usize)?;
    let mut records: Vec<Record> = Vec::new();
    for relation in &relations {
        records.extend(selected(db, relation, position, None, &mut remaining).await?
            .into_iter().map(|(key, bytes)| Record { key, bytes }));
    }
    for record in &records { observe(&mut dependencies, record)?; }
    if !db.closed(&dependencies)?.is_empty() { return Err(Refusal::InvalidHistory); }
    let tip = tip(db, &relations, position, &schema, dependencies).await?;
    Ok((tip, Baseline { records, schema }))
}

fn difference(mut before: Rows, after: Rows) -> Vec<Edit> {
    let mut edits = Vec::new();
    for (key, bytes) in after {
        let prior = before.remove(&key);
        if prior.as_ref() != Some(&bytes) {
            edits.push(Edit::Put {
                before: prior.map(|bytes| Record { key, bytes }),
                after: Record { key, bytes },
            });
        }
    }
    edits.extend(before.into_iter().map(|(key, bytes)| Edit::Remove(Record { key, bytes })));
    edits
}

fn observe(units: &mut BTreeSet<[u8; 32]>, record: &Record) -> Result<(), Refusal> {
    for unit in decode(&record.bytes)?.units {
        units.insert(unit_id(&unit));
        if units.len() > MAX_BYTES / 32 { return Err(Refusal::TooLarge); }
    }
    Ok(())
}

pub async fn resume(
    db: &impl Capture, prior: &SourceTip, through: u64, budget: usize, turns: u64,
) -> Result<Advancement, Refusal> {
    let frontier = db.frontier();
    let turns = turns.min(4096);
    let budget = budget.min(MAX_BYTES);
    let relations = &prior.relations;
    let ancestry = if frontier.owns(prior) && prior.position >= frontier.floor {
        Some(db.ancestry(prior.position).await?.ok_or(Refusal::OutsideArchive)?)
    } else { None };
    let mut opened = None;
    if ancestry == Some(prior.ancestry) && (1..=256).contains(&relations.len()) {
        let schema = catalog(db, relations, prior.position, budget).await?;
        if &tip(db, relations, prior.position, &schema, prior.dependencies.clone()).await? != prior {
            return Err(Refusal::InvalidHistory);
        }
        opened = Some(schema);
    }
    let closed = if opened.is_some() { db.closed(&prior.dependencies)? } else { BTreeSet::new() };
    let plan = frontier.plan(prior, through, turns, |_| ancestry,
        || opened.ok_or(Refusal::InvalidHistory), || closed)?;
    let mut schema = match plan {
        Continuation::Current(_) => return Ok(Continuation::Current(prior.clone())),
        Continuation::Changes(schema) => schema,
        Continuation::Invalidated { closed } => return Ok(Continuation::Invalidated { closed }),
        Continuation::Collected { floor } => return Ok(Continuation::Collected { floor }),
        Continuation::Replaced => return Ok(Continuation::Replaced),
        Continuation::BudgetExceeded { through } => return Ok(Continuation::BudgetExceeded { through }),
    };
    let mut remaining = budget;
    let mut dependencies = prior.dependencies.clone();
    let mut records = Vec::new();
    for position in prior.position + 1..=through {
        let cut = db.stamp(position).await?;
        let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
        let next = match catalog(db, relations, position, budget).await {
            Err(Refusal::TooLarge) => return Ok(Continuation::BudgetExceeded { through: position - 1 }),
            result => result?,
        };
        let mut edits = Vec::new();
        for relation in relations {
            let ids = db.changed_addresses(&name(relation)?, &relation.place, position);
            if ids.as_ref().is_some_and(BTreeSet::is_empty) { continue; }
            // Large key sets use the bounded scan, avoiding an oversized IN filter.
            let ids = ids.as_ref().filter(|keys| keys.len() <= 64);
            let before = match selected(db, relation, position - 1, ids, &mut remaining).await {
                Err(Refusal::TooLarge) => return Ok(Continuation::BudgetExceeded { through: position - 1 }),
                result => result?,
            };
            let after = match selected(db, relation, position, ids, &mut remaining).await {
                Err(Refusal::TooLarge) => return Ok(Continuation::BudgetExceeded { through: position - 1 }),
                result => result?,
            };
            edits.extend(difference(before, after));
        }
        let changed = if next != schema {
            if charge(&mut remaining, codec().serialized_size(&next).map_err(|_| Refusal::TooLarge)? as usize).is_err() {
                return Ok(Continuation::BudgetExceeded { through: position - 1 });
            }
            schema = next;
            Some(schema.clone())
        } else { None };
        for edit in &edits {
            if let Some(record) = edit.images().1 { observe(&mut dependencies, record)?; }
        }
        records.push(Turn { position, timestamp_us, schema: changed, edits });
    }
    let closed = db.closed(&dependencies)?;
    if !closed.is_empty() { return Ok(Continuation::Invalidated { closed }); }
    let tip = tip(db, relations, through, &schema, dependencies).await?;
    Ok(Continuation::Changes((tip, records)))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn transitions_preserve_both_sides_without_repeating_unchanged_values() {
        let prior = Rows::from([([1; 32], vec![1]), ([2; 32], vec![2])]);
        let next = Rows::from([([2; 32], vec![2]), ([3; 32], vec![3])]);
        assert!(difference(prior.clone(), prior.clone()).is_empty());
        let edits = difference(prior, next);
        assert!(matches!(edits.as_slice(), [Edit::Put { before: None, after }, Edit::Remove(old)]
            if old.key == [1; 32] && after.bytes == [3]));
    }
}
