//! Exact owner-side export. Only the publisher projects this private history
//! into replica tokens. Every value is read with an explicit one-place grant.
use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_typed::{
    filter::{Column, Filter, Keyset, Predicate, ValidSelect},
    model::{ValidMode, Value},
    query::{Answer, Projection, Query, Shape},
};
use rtdb_value::{labels::{LabelScope, ReaderScope}, unit_digest::UnitDigest};
use sha2::{Digest as _, Sha256};

pub use rtdb_history::archive::{Relation, SourceTip};
pub use rtdb_typed::model::{Row as TypedRow, TableDef, TableName};

use super::{AnswerGuard, LocalDatabase, archive::{MAX_BYTES, Refusal, RowKey, codec}};
use crate::memory::MemoryDatabase;

pub fn relation(table: &TableName, place: &[u8]) -> Relation {
    Relation { table: table.to_string(), place: place.to_vec() }
}

pub fn unit_id(unit: &[u8]) -> [u8; 32] { UnitDigest::of(unit).0 }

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

pub struct Baseline {
    pub records: Vec<Record>,
    pub schema: Vec<TableDef>,
}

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

pub struct Turn {
    pub position: u64,
    pub timestamp_us: u64,
    /// Complete replacement catalog at this position, when it changed.
    pub schema: Option<Vec<TableDef>>,
    pub edits: Vec<Edit>,
}

/// The keeper generation and in-memory owner borrow cover publication.
pub struct Export<'a, T> {
    _owner: &'a LocalDatabase,
    tip: SourceTip,
    records: T,
    _held: Option<AnswerGuard>,
}

impl<T> Export<'_, T> {
    pub fn publish<U>(self, release: impl FnOnce(SourceTip, T) -> U) -> U {
        let output = release(self.tip, self.records);
        drop(self._held);
        output
    }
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

fn catalog(db: &MemoryDatabase, relations: &[Relation], at: u64) -> Result<Vec<TableDef>, Refusal> {
    let mut schema = BTreeMap::new();
    for relation in relations {
        let table = name(relation)?;
        if schema.contains_key(&table) { continue; }
        let def = db.place_relation_at(&table, at).map_err(|_| Refusal::InvalidHistory)?;
        // Instant series use their own change algebra. A wall clock expiry
        // does not require an edit and cannot use this address stream.
        if def.valid_mode == ValidMode::Instant || def.expires { return Err(Refusal::InvalidHistory); }
        schema.insert(table, def.clone());
    }
    Ok(schema.into_values().collect())
}

fn tip(
    db: &MemoryDatabase, owner: &LocalDatabase, relations: &[Relation], position: u64, schema: &[TableDef],
) -> Result<SourceTip, Refusal> {
    let cut = db.retained_stamp(position).ok_or(Refusal::OutsideArchive)?;
    let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
    let database = cut.basis.database_id();
    let incarnation = owner.keeper_incarnation();
    let mut hash = Sha256::new_with_prefix(b"rtdb/transition/basis/v2\0");
    let ancestry = db.transition_ancestry(position).ok_or(Refusal::OutsideArchive)?;
    hash.update(ancestry);
    hash.update(codec().serialize(&(database, incarnation, relations, position, timestamp_us, schema))
        .map_err(|_| Refusal::TooLarge)?);
    for unit in db.transition_closures() { hash.update(unit); }
    Ok(SourceTip { database, incarnation, ancestry, relations: relations.to_vec(), position, timestamp_us, digest: hash.finalize().into() })
}

async fn selected(
    db: &MemoryDatabase, relation: &Relation, position: u64, ids: Option<&BTreeSet<Vec<u8>>>, remaining: &mut usize,
) -> Result<Rows, Refusal> {
    let table = name(relation)?;
    let at = db.retained_stamp(position).ok_or(Refusal::OutsideArchive)?;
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
        let read = db.read(&[request], Some(position), &scope, 64 << 20, at.system_time, None)
            .await.map_err(|_| Refusal::InvalidHistory)?;
        if db.admit_read(&read).map_err(|_| Refusal::InvalidHistory)?.cut() != at { return Err(Refusal::InvalidHistory); }
        let answer = read.result.answers.into_iter().next().ok_or(Refusal::InvalidHistory)?;
        let Answer::Rows { rows: page, resume } = answer.answer else { return Err(Refusal::InvalidHistory) };
        if resume.is_some() && (page.is_empty() || resume == after) { return Err(Refusal::InvalidHistory); }
        for (row, _) in page {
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

fn hold(owner: &LocalDatabase, db: &MemoryDatabase) -> Result<Option<AnswerGuard>, Refusal> {
    let (cut, guard) = owner.guard_cut().map_err(|_| Refusal::InvalidHistory)?;
    if cut != db.cut() { return Err(Refusal::InvalidHistory); }
    Ok(guard)
}

/// For the installation's custody owner only. A durable source must
/// match the original keeper store, including across writer replacement.
/// Do not export the database-wide set to a scoped subscriber.
pub fn with_closures<T>(
    owner: &LocalDatabase, prior: &SourceTip, publish: impl FnOnce(u64, BTreeSet<[u8; 32]>) -> T,
) -> Result<T, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let cut = db.cut().basis;
    if owner.keeper_incarnation() != prior.incarnation || cut.database_id() != prior.database || cut.position() < prior.position {
        return Err(Refusal::InvalidHistory);
    }
    match db.transition_ancestry(prior.position) {
        Some(id) if id != prior.ancestry => return Err(Refusal::InvalidHistory),
        None if prior.incarnation.is_none() => return Err(Refusal::OutsideArchive),
        _ => {}
    }
    let _guard = hold(owner, &db)?;
    Ok(publish(cut.position(), db.transition_closures()))
}

pub async fn baseline(owner: &LocalDatabase, mut relations: Vec<Relation>) -> Result<Export<'_, Baseline>, Refusal> {
    relations.sort();
    if !(1..=256).contains(&relations.len()) || relations.windows(2).any(|p| matches!(p, [left, right] if left == right)) {
        return Err(Refusal::InvalidHistory);
    }
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let position = db.cut().basis.position();
    let schema = catalog(&db, &relations, position)?;
    let tip = tip(&db, owner, &relations, position, &schema)?;
    let mut remaining = MAX_BYTES;
    let mut records = Vec::new();
    for relation in &relations {
        records.extend(selected(&db, relation, position, None, &mut remaining).await?
            .into_iter().map(|(key, bytes)| Record { key, bytes }));
    }
    Ok(Export { _owner: owner, tip, records: Baseline { records, schema }, _held: hold(owner, &db)? })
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

/// Validate an independently stored private cursor even when the head
/// position is unchanged. Check closures before releasing cached answers.
pub fn current<'a>(owner: &'a LocalDatabase, expected: &SourceTip) -> Result<Export<'a, ()>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    if db.cut().basis.position() != expected.position { return Err(Refusal::InvalidHistory); }
    let schema = catalog(&db, &expected.relations, expected.position)?;
    let checked = tip(&db, owner, &expected.relations, expected.position, &schema)?;
    if checked != *expected { return Err(Refusal::InvalidHistory); }
    Ok(Export { _owner: owner, tip: checked, records: (), _held: hold(owner, &db)? })
}

pub async fn suffix<'a>(owner: &'a LocalDatabase, prior: &SourceTip, through: u64) -> Result<Export<'a, Vec<Turn>>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let relations = &prior.relations;
    if through <= prior.position || through > db.cut().basis.position()
        || !(1..=256).contains(&relations.len()) || relations.windows(2).any(|p| matches!(p, [left, right] if left >= right)) {
        return Err(Refusal::InvalidHistory);
    }
    if through - prior.position > 4096 { return Err(Refusal::TooLarge); }
    let mut remaining = MAX_BYTES;
    let mut schema = catalog(&db, relations, prior.position)?;
    if &tip(&db, owner, relations, prior.position, &schema)? != prior { return Err(Refusal::InvalidHistory); }
    let mut records = Vec::new();
    for position in prior.position + 1..=through {
        let cut = db.retained_stamp(position).ok_or(Refusal::OutsideArchive)?;
        let timestamp_us = u64::try_from(cut.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
        let next = catalog(&db, relations, position)?;
        let mut edits = Vec::new();
        for relation in relations {
            let ids = db.changed_addresses(&name(relation)?, &relation.place, position);
            if ids.as_ref().is_some_and(BTreeSet::is_empty) { continue; }
            // Large key sets use the bounded scan, avoiding an oversized IN filter.
            let ids = ids.as_ref().filter(|keys| keys.len() <= 64);
            let before = selected(&db, relation, position - 1, ids, &mut remaining).await?;
            let after = selected(&db, relation, position, ids, &mut remaining).await?;
            edits.extend(difference(before, after));
        }
        let changed = if next != schema {
            charge(&mut remaining, codec().serialized_size(&next).map_err(|_| Refusal::TooLarge)? as usize)?;
            schema = next;
            Some(schema.clone())
        } else { None };
        records.push(Turn { position, timestamp_us, schema: changed, edits });
    }
    let tip = tip(&db, owner, relations, through, &schema)?;
    Ok(Export { _owner: owner, tip, records, _held: hold(owner, &db)? })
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
