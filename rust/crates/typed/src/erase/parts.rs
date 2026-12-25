//! When an erase by unit names its versions in later records instead of its own.
//!
//! One record of a log carries at most a few megabytes, and an erase names every version it ends. An erase of more than
//! that closes its units in its own record and leaves the versions to later ones. The first record carries every other operation
//! of the batch, its conditions and its answer, so a caller can record in one transaction that it erased. The units close first because a closed
//! unit alone hides every row that carries it and refuses every later write of one. So nothing is readable from the first
//! record on, and the versions still to name can only become fewer.

use std::collections::BTreeSet;

use rtdb_value::id::TableRef;

use crate::{model::TableName, submit::Write};

/// About how many bytes of versions one record names. A record holds 4 MiB once compressed, so this leaves room for what
/// the rows were charged for, which [`row_bytes`] does not count.
pub const ERASE_PART_BYTES: u64 = 4 << 20;

/// About how many bytes a record takes to name one row under a storage key of `key` bytes, besides its versions: the row, its
/// change entry, its ledger subject and the posting under each erased unit it carries.
pub fn row_bytes<'u>(key: usize, units: impl IntoIterator<Item = &'u Vec<u8>>) -> u64 {
    let postings: usize = units.into_iter().map(|unit| unit.len() + key + 64).sum();
    (384 + 4 * key + postings) as u64
}

/// About how many bytes one exact version takes there.
pub const VERSION_BYTES: u64 = 32;

/// About how many bytes one entry of the unit index takes there that goes without a version, where the row's storage key
/// has `key` bytes.
pub fn posting_bytes(key: usize) -> u64 { (key + 128) as u64 }

/// About how many bytes one ended `expires` entry of a row takes there, whose storage key has `key` bytes.
pub fn end_bytes(key: usize) -> u64 { (2 * key + 128) as u64 }

/// The rows that an erase leaves to later records.
#[derive(Debug, Default, Eq, PartialEq)]
pub struct Left {
    rows: BTreeSet<(TableName, Vec<u8>)>,
    /// How many of their versions and of the stray entries those records name, and at least one.
    pub versions: usize,
}

impl Left {
    pub fn contains(&self, table: &TableRef, key: &[u8]) -> bool {
        TableName::new(&table.schema, &table.table).is_some_and(|table| self.rows.contains(&(table, key.to_vec())))
    }
}

/// The rows that a write other than an erase changes. An erase names those in its own record, because what the batch does to
/// one of them depends on the erase: a total that keeps erased rows goes on counting the version that a put replaces.
fn changed(writes: &[Write]) -> BTreeSet<(TableName, Vec<u8>)> {
    writes.iter().filter(|write| !matches!(write, Write::Erase { .. })).filter_map(Write::row_key)
        .map(|(table, key)| (table.clone(), key)).collect()
}

/// Whether `writes`, whose record leaves rows to later ones, name only rows that the batch changes in another way too.
pub fn names_only_changed(writes: &[Write]) -> bool {
    let changed = changed(writes);
    writes.iter().filter(|write| matches!(write, Write::Erase { .. })).filter_map(Write::row_key)
        .all(|(table, key)| changed.contains(&(table.clone(), key)))
}

/// Takes the erase of each row that no other write changes out of `writes`, where all of them take more than `budget` bytes.
/// `starts` are the positions in `writes` where each operation of the batch begins, and follow. `None` leaves both as they are.
///
/// The rest of the batch stays whole: only the names of the rows can wait, since the closed units already hide them.
/// `beyond` counts the versions of a row that its erase does not name. A row has some only where the ones that it names take more
/// than `budget`, so such a row always leaves unless the batch changes it. `strays` counts the entries of the unit index that lead
/// to no version ([`crate::submit::Predecessor::stray_postings`]). Only a later record ends them, so with one of them the rows
/// leave whatever they take.
pub fn leave<'a>(
    writes: &mut Vec<Write>, starts: impl IntoIterator<Item = &'a mut usize>, budget: u64, beyond: impl Fn(&TableName, &[u8]) -> usize, strays: usize,
) -> Option<Left> {
    if strays == 0 && writes.iter().map(bytes).fold(0, u64::saturating_add) <= budget { return None; }
    let changed = changed(writes);
    let mut left = Left { versions: strays, ..Left::default() };
    // How many writes left before each position.
    let mut before = Vec::with_capacity(writes.len() + 1);
    let mut taken = 0;
    writes.retain(|write| {
        before.push(taken);
        let Write::Erase { table, key, versions, .. } = write else { return true };
        let row = (table.clone(), key.clone());
        if changed.contains(&row) { return true; }
        left.versions = left.versions.saturating_add(versions.len()).saturating_add(beyond(table, key));
        left.rows.insert(row);
        taken += 1;
        false
    });
    before.push(taken);
    #[allow(clippy::indexing_slicing, reason = "A start is a position in `writes` or its end, and `before` has one entry for each.")]
    for start in starts { *start -= before[*start]; }
    (left.versions != 0).then_some(left)
}

/// About how many bytes `write` takes in a record. The copies of one value that a record holds compress to one.
fn bytes(write: &Write) -> u64 {
    match write {
        Write::Erase { key, units, versions, expiries, .. } => row_bytes(key.len(), units)
            .saturating_add(VERSION_BYTES.saturating_mul(versions.len() as u64))
            .saturating_add(end_bytes(key.len()).saturating_mul(expiries.len() as u64)),
        write => bincode::serialized_size(write).unwrap_or(u64::MAX),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::{Row, ValidTime}, submit::VersionAt};
    use rtdb_value::timestamp::Timestamp;

    fn docs() -> TableName { TableName::new("app", "docs").unwrap() }

    fn erase(id: &[u8], versions: usize) -> Write {
        let versions = (0..versions).map(|at| VersionAt { system_from: Timestamp(at as i64), version: at as u64, ordinal: 0 }).collect();
        Write::Erase { table: docs(), key: rtdb_value::place::row_key(b"p", id), permit: [7; 32], units: [b"gone".to_vec()].into(), versions, ends_visible: true, expiries: BTreeSet::new() }
    }

    fn put(id: &[u8]) -> Write {
        Write::Put { table: docs(), row: Row {
            id: id.to_vec(), place: b"p".to_vec(), units: BTreeSet::new(), valid: ValidTime::ALWAYS, expires: None, columns: Default::default(),
        } }
    }

    #[test]
    fn a_batch_leaves_rows_to_later_records_only_past_the_budget() {
        let whole = vec![put(b"kept"), erase(b"a", 2), erase(b"b", 1)];
        let (none, a) = (|_: &TableName, _: &[u8]| 0, rtdb_value::place::row_key(b"p", b"a"));
        let size: u64 = whole.iter().map(bytes).sum();
        let mut writes = whole.clone();
        assert_eq!(leave(&mut writes, [], size, none, 0), None);
        assert_eq!(writes, whole);
        let left = leave(&mut writes, [], size - 1, |_, key| usize::from(key == a) * 7, 0).unwrap();
        assert_eq!((left.versions, left.rows.len()), (10, 2), "those that the erase of a row does not name count too");
        assert_eq!(writes, [put(b"kept")]);
        assert_eq!(leave(&mut writes, [], 0, none, 0), None, "a batch that names no row leaves none");
        assert_eq!(leave(&mut writes, [], u64::MAX, none, 2).map(|left| left.versions), Some(2), "a later record ends the stray entries");
    }

    /// The erase comes between two other operations, and the batch puts one of its rows again.
    #[test]
    fn a_row_that_the_batch_changes_is_named_at_once_and_every_operation_keeps_its_writes() {
        let mut writes = vec![put(b"first"), erase(b"a", 1), erase(b"again", 1), erase(b"b", 1), put(b"again"), put(b"last")];
        let mut starts = [0, 1, 4, 5, 6];
        assert!(!names_only_changed(&writes));
        let left = leave(&mut writes, &mut starts, 0, |_, _| 0, 0).unwrap();
        assert_eq!(writes, [put(b"first"), erase(b"again", 1), put(b"again"), put(b"last")]);
        assert_eq!(starts, [0, 1, 2, 3, 4]);
        assert!(names_only_changed(&writes));
        assert!(left.contains(&docs().table_ref(), &rtdb_value::place::row_key(b"p", b"a")));
        assert!(!left.contains(&docs().table_ref(), &rtdb_value::place::row_key(b"p", b"again")));
    }
}
