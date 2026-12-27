//! Cut-complete export of a single typed place from an owner-held local database.
//! This reference fold favors exactness over speed. Every intervening version
//! is opened, including those without a visible edit. No caller supplies edits.
use std::collections::{BTreeMap, BTreeSet};

use bincode::Options;
use rtdb_typed::{
    filter::{Keyset, Predicate, ValidSelect},
    query::{Answer, Projection, Query, Shape},
};
use rtdb_value::labels::{LabelScope, ReaderScope};
use sha2::{Digest as _, Sha256};

pub use rtdb_history::archive::SourceTip;
pub use rtdb_typed::model::{Row as TypedRow, TableName};

use super::{MAX_BYTES, Refusal, RowKey, codec};
use crate::{durable::{AnswerGuard, LocalDatabase}, memory::MemoryDatabase};

pub struct Record {
    pub key: RowKey,
    pub bytes: Vec<u8>,
}

pub fn decode(bytes: &[u8]) -> Result<TypedRow, Refusal> {
    codec().deserialize(bytes).map_err(|_| Refusal::Corrupt)
}

pub enum Edit {
    Put(Record),
    Remove(RowKey),
}

pub struct Turn {
    pub position: u64,
    pub timestamp_us: u64,
    pub edits: Vec<Edit>,
}

/// Consume the selected history while the writer generation is held.
/// The callback decides custody and publishes all records as one update.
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

async fn selected(
    db: &MemoryDatabase, table: &TableName, place: &[u8], position: u64, remaining: &mut usize,
) -> Result<(SourceTip, Rows), Refusal> {
    if place.is_empty() || table.schema != "app" { return Err(Refusal::InvalidHistory); }
    let at = db.retained_stamp(position).ok_or(Refusal::OutsideArchive)?;
    let def = db.place_relation_at(table, position).map_err(|_| Refusal::InvalidHistory)?;
    if def.valid_mode != rtdb_typed::model::ValidMode::None || def.expires {
        return Err(Refusal::InvalidHistory);
    }
    let timestamp_us = u64::try_from(at.system_time.0).map_err(|_| Refusal::InvalidHistory)?;
    let database = at.basis.database_id();
    let predicate = Predicate {
        table: table.clone(), places: BTreeSet::from([place.to_vec()]), families: BTreeSet::new(),
        valid: ValidSelect::All, filter: None,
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
            if row.place != place { return Err(Refusal::InvalidHistory); }
            let key = Sha256::digest(row.key()).into();
            let bytes = codec().serialize(&row).map_err(|_| Refusal::TooLarge)?;
            charge(remaining, 64)?;
            charge(remaining, bytes.len())?;
            if rows.insert(key, bytes).is_some() { return Err(Refusal::InvalidHistory); }
        }
        if resume.is_none() { break; }
        after = resume;
    }
    let mut hash = Sha256::new_with_prefix(b"rtdb/archive/typed-place/v1\0");
    let table = table.to_string();
    hash.update(database);
    for part in [table.as_bytes(), place] {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part);
    }
    hash.update(position.to_le_bytes());
    hash.update(timestamp_us.to_le_bytes());
    for (key, bytes) in &rows {
        hash.update(key);
        hash.update((bytes.len() as u64).to_le_bytes());
        hash.update(bytes);
    }
    Ok((SourceTip { database, table, place: place.to_vec(), position, timestamp_us, digest: hash.finalize().into() }, rows))
}

fn hold(owner: &LocalDatabase, db: &MemoryDatabase) -> Result<Option<AnswerGuard>, Refusal> {
    let (cut, guard) = owner.guard_cut().map_err(|_| Refusal::InvalidHistory)?;
    if cut != db.cut() { return Err(Refusal::InvalidHistory); }
    Ok(guard)
}

pub async fn baseline<'a>(
    owner: &'a LocalDatabase, table: &TableName, place: &[u8],
) -> Result<Export<'a, Vec<Record>>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let mut remaining = MAX_BYTES;
    let (tip, rows) = selected(&db, table, place, db.cut().basis.position(), &mut remaining).await?;
    let records = rows.into_iter().map(|(key, bytes)| Record { key, bytes }).collect();
    Ok(Export { _owner: owner, tip, records, _held: hold(owner, &db)? })
}

fn difference(before: &Rows, after: &Rows) -> Vec<Edit> {
    let removed = before.keys().filter(|key| !after.contains_key(*key)).map(|&key| Edit::Remove(key));
    let puts = after.iter().filter(|(key, bytes)| before.get(*key) != Some(*bytes))
        .map(|(&key, bytes)| Edit::Put(Record { key, bytes: bytes.clone() }));
    removed.chain(puts).collect()
}

pub async fn suffix<'a>(owner: &'a LocalDatabase, prior: &SourceTip, through: u64) -> Result<Export<'a, Vec<Turn>>, Refusal> {
    let db = owner.snapshot().map_err(|_| Refusal::InvalidHistory)?;
    let table = TableName::try_from(prior.table.clone()).map_err(|_| Refusal::InvalidHistory)?;
    if through <= prior.position || through > db.cut().basis.position() || prior.database != db.cut().basis.database_id() {
        return Err(Refusal::InvalidHistory);
    }
    if through - prior.position > 4096 { return Err(Refusal::TooLarge); }
    let mut remaining = MAX_BYTES;
    let (mut tip, mut rows) = selected(&db, &table, &prior.place, prior.position, &mut remaining).await?;
    if &tip != prior { return Err(Refusal::InvalidHistory); }
    let mut records = Vec::new();
    for position in prior.position + 1..=through {
        let (next, current) = selected(&db, &table, &prior.place, position, &mut remaining).await?;
        if next.timestamp_us < tip.timestamp_us { return Err(Refusal::InvalidHistory); }
        records.push(Turn { position, timestamp_us: next.timestamp_us, edits: difference(&rows, &current) });
        tip = next;
        rows = current;
    }
    Ok(Export { _owner: owner, tip, records, _held: hold(owner, &db)? })
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hidden_or_removed_values_leave_only_a_key_and_unchanged_turns_are_empty() {
        let prior = Rows::from([([1; 32], vec![1]), ([2; 32], vec![2])]);
        let next = Rows::from([([2; 32], vec![2]), ([3; 32], vec![3])]);
        assert!(difference(&prior, &prior).is_empty());
        let edits = difference(&prior, &next);
        assert!(matches!(edits.as_slice(), [Edit::Remove(k), Edit::Put(row)] if *k == [1; 32] && row.bytes == [3]));
    }
}
