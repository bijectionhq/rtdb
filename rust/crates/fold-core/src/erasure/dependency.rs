//! What a retained receipt depends on, beside the raw units of the rows it read and wrote (`spec/erasure.allium`
//! ReceiptsRedactWhatErasureCovers).
//!
//! A dependency is an entry of the receipt row's `_units` attachment. A raw unit stands for itself. Two reserved entries
//! name what no unit can: one row, by its table and iid, and the aggregates, whose contributing rows no bounded read
//! lists. Every carrier of an attachment names an entry by its [`UnitDigest`], so the unit filters, zone maps and purge
//! search cover the reserved entries unchanged.
//!
//! A closed unit stays closed, so it redacts a receipt whatever their order. A reserved entry is closed only for receipts
//! ordered before the erase ([`super::LineageErasures::closes_dependency`]): a receipt decided after it read masked rows.

use std::{collections::BTreeSet, sync::LazyLock};

use rtdb_value::{id::{Iid, TableRef}, unit_digest::UnitDigest};
use sha2::{Digest, Sha256};

const DOMAIN: &[u8] = b"rtdb.receipt-dependency.v1\0";
const AGGREGATE: u8 = 0;
const SUBJECT: u8 = 1;

/// The rows one receipt names before they widen to the aggregate entry, which bounds the receipt row and its record.
pub const MAX_SUBJECTS: usize = 256;

static AGGREGATE_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| UnitDigest::of(&aggregate()).0);

/// The entry of a decision that judged an aggregate: every later erase of the lineage redacts its receipt.
pub fn aggregate() -> Vec<u8> { [DOMAIN, &[AGGREGATE]].concat() }

/// The entry of a decision that read, wrote or counted the row `iid` of `table`.
pub fn subject(table: &TableRef, iid: Iid) -> Vec<u8> {
    let mut digest = Sha256::new();
    for name in [&table.schema, &table.table] {
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
    }
    digest.update(iid.0);
    [DOMAIN, &[SUBJECT], digest.finalize().as_slice()].concat()
}

pub fn aggregate_digest() -> [u8; 32] { *AGGREGATE_DIGEST }

pub fn subject_digest(table: &TableRef, iid: Iid) -> [u8; 32] { UnitDigest::of(&subject(table, iid)).0 }

/// Widens more than [`MAX_SUBJECTS`] rows to the aggregate entry, which every erase that closes one of them closes too.
pub fn bounded(mut entries: BTreeSet<Vec<u8>>) -> BTreeSet<Vec<u8>> {
    let is_subject = |entry: &Vec<u8>| entry.strip_prefix(DOMAIN).is_some_and(|body| body.first() == Some(&SUBJECT));
    if entries.iter().filter(|entry| is_subject(entry)).count() > MAX_SUBJECTS {
        entries.retain(|entry| !is_subject(entry));
        entries.insert(aggregate());
    }
    entries
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_dependency_names_its_table_and_row_and_widens_past_its_bound() {
        let (one, other) = (TableRef::new("ab", "c"), TableRef::new("a", "bc"));
        assert_ne!(subject(&one, Iid([1; 16])), subject(&other, Iid([1; 16])));
        assert_ne!(subject(&one, Iid([1; 16])), subject(&one, Iid([2; 16])));

        let rows = |count: usize| (0..count).map(|row| subject(&one, Iid((row as u128).to_be_bytes())))
            .chain([b"raw-unit".to_vec()]).collect::<BTreeSet<_>>();
        assert_eq!(bounded(rows(MAX_SUBJECTS)), rows(MAX_SUBJECTS));
        assert_eq!(bounded(rows(MAX_SUBJECTS + 1)), BTreeSet::from([b"raw-unit".to_vec(), aggregate()]));
    }
}
