//! When an erase by unit names its versions in later records instead of its own.
//!
//! One record of a log carries at most a few megabytes, and an erase names every version it ends. An erase of more than
//! that closes its units in its own record and leaves the versions to later ones. The units close first because a closed
//! unit alone hides every row that carries it and refuses every later write of one. So nothing is readable from the first
//! record on, and the versions still to name can only become fewer.

use std::collections::BTreeSet;

use crate::submit::{Mutation, Predecessor, Refusal, UnitVersion};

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

/// How many versions the erase `ops` leaves to later records, `None` where its own record names them. Only a batch of erases
/// alone is taken apart: a later record repeats nothing else, and the rest of a batch must land whole.
pub fn deferred<V: Predecessor + ?Sized>(view: &V, unconditional: bool, ops: &[Mutation]) -> Result<Option<usize>, Refusal> {
    if !view.erases_in_parts() || !unconditional || ops.is_empty() { return Ok(None); }
    let mut units = BTreeSet::new();
    for op in ops {
        let Mutation::Erase(erase) = op else { return Ok(None) };
        units.extend(erase.units.iter().cloned());
    }
    Ok(owed(view.unit_versions()?, &units, ERASE_PART_BYTES))
}

/// How many of `versions` carry one of `units`, where naming them takes more than `budget` bytes.
fn owed(versions: &[UnitVersion], units: &BTreeSet<Vec<u8>>, budget: u64) -> Option<usize> {
    let mut rows = BTreeSet::new();
    let (mut bytes, mut count) = (0_u64, 0);
    for version in versions.iter().filter(|version| !version.units.is_disjoint(units)) {
        if rows.insert((&version.table, version.key.as_slice())) {
            bytes = bytes.saturating_add(row_bytes(version.key.len(), version.units.intersection(units)));
        }
        bytes = bytes.saturating_add(VERSION_BYTES);
        count += 1;
    }
    (bytes > budget).then_some(count)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{model::TableName, submit::VersionAt};
    use rtdb_value::timestamp::Timestamp;

    fn version(key: &[u8], unit: &[u8], at: i64) -> UnitVersion {
        UnitVersion {
            table: TableName::new("public", "docs").unwrap(), key: key.to_vec(), units: [unit.to_vec()].into(), row: None, origin: 1,
            version: VersionAt { system_from: Timestamp(at), version: 1, ordinal: 0 },
        }
    }

    #[test]
    fn an_erase_leaves_its_versions_to_later_records_only_past_the_budget() {
        let gone: BTreeSet<Vec<u8>> = [b"gone".to_vec()].into();
        let versions = [version(b"a", b"gone", 1), version(b"a", b"gone", 2), version(b"b", b"gone", 3), version(b"c", b"kept", 4)];
        let whole = 2 * row_bytes(1, &gone) + 3 * VERSION_BYTES;
        assert_eq!(owed(&versions, &gone, whole), None, "a version of another unit costs nothing");
        assert_eq!(owed(&versions, &gone, whole - 1), Some(3));
        assert_eq!(owed(&[], &gone, 0), None, "an erase that reaches no version owes none");
    }
}
