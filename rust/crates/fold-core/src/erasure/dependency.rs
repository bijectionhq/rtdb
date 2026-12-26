//! What a retained receipt depends on (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
//!
//! A dependency is an entry of the receipt row's `_units` attachment. A raw unit stands for itself. Reserved entries name
//! what no unit can. Every carrier of an attachment names an entry by its [`UnitDigest`], so the unit filters, zone maps and
//! purge search cover the reserved entries unchanged.
//!
//! A closed unit stays closed, so it redacts a receipt whatever their order. Any other entry is closed only for receipts
//! ordered before the erase ([`super::LineageErasures::closes_dependency`]): a receipt decided after it read masked rows.
//! So no request may name a reserved entry as a unit ([`rtdb_value::unit_digest::names_receipt_dependency`]).

use std::{collections::{BTreeMap, BTreeSet}, sync::LazyLock};

use rtdb_value::{id::{Iid, TableRef}, unit_digest::{RECEIPT_DEPENDENCY as DOMAIN, UnitDigest}};
use sha2::{Digest, Sha256};

use super::dependency_step::{self, Coverage, Dependency};

const ANY: u8 = 0;
const SUBJECT: u8 = 1;
const AGGREGATE: u8 = 2;
const UNRESOLVED: u8 = 3;
const WITHHELD: u8 = 4;

/// The rows one receipt names before they widen to their tables, and the tables before they widen to the lineage. It
/// bounds the receipt row and its record.
pub const MAX_NAMED: usize = 256;

static ANY_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| UnitDigest::of(&reserved(ANY)).0);
static UNRESOLVED_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| UnitDigest::of(&reserved(UNRESOLVED)).0);
static WITHHELD_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| UnitDigest::of(&withheld()).0);

fn reserved(kind: u8) -> Vec<u8> { [DOMAIN, &[kind]].concat() }

fn named(kind: u8, table: &TableRef, iid: Option<Iid>) -> Vec<u8> {
    let mut digest = Sha256::new();
    for name in [&table.schema, &table.table] {
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
    }
    if let Some(iid) = iid { digest.update(iid.0); }
    [DOMAIN, &[kind], digest.finalize().as_slice()].concat()
}

/// The entry of a decision whose own erase covers what its answer discloses: no retry ever reads the answer.
pub fn withheld() -> Vec<u8> { reserved(WITHHELD) }

pub fn any_digest() -> [u8; 32] { *ANY_DIGEST }

pub fn unresolved_digest() -> [u8; 32] { *UNRESOLVED_DIGEST }

pub fn withheld_digest() -> [u8; 32] { *WITHHELD_DIGEST }

/// What the entry with this digest names.
pub(super) fn entry_of(digest: &[u8; 32]) -> Dependency {
    dependency_step::classify(digest, &WITHHELD_DIGEST, &UNRESOLVED_DIGEST, &ANY_DIGEST)
}

pub fn subject_digest(table: &TableRef, iid: Iid) -> [u8; 32] { UnitDigest::of(&named(SUBJECT, table, Some(iid))).0 }

pub fn aggregate_digest(table: &TableRef) -> [u8; 32] { UnitDigest::of(&named(AGGREGATE, table, None)).0 }

/// What one decision depends on, as it is collected.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Dependencies {
    units: BTreeSet<Vec<u8>>,
    rows: BTreeMap<TableRef, BTreeSet<Iid>>,
    tables: BTreeSet<TableRef>,
    any: bool,
}

impl Dependencies {
    /// A unit attached to a row version the decision read, counted or wrote.
    pub fn units(&mut self, units: impl IntoIterator<Item = Vec<u8>>) { self.units.extend(units); }

    /// A row the decision read, counted or looked for.
    pub fn row(&mut self, table: &TableRef, iid: Iid) {
        if !self.rows.get(table).is_some_and(|rows| rows.contains(&iid)) {
            self.rows.entry(table.clone()).or_default().insert(iid);
        }
    }

    /// A fold over rows of `table` that no bounded read lists, so an erase that names any row of it may have changed it.
    pub fn aggregate(&mut self, table: &TableRef) {
        if !self.tables.contains(table) { self.tables.insert(table.clone()); }
    }

    /// A fold whose rows' table its carrier does not name.
    pub fn any(&mut self) { self.any = true; }

    pub fn extend(&mut self, other: Self) {
        self.units.extend(other.units);
        for (table, rows) in other.rows { self.rows.entry(table).or_default().extend(rows); }
        self.tables.extend(other.tables);
        self.any |= other.any;
    }

    /// The attachment's entries. An erase that closes an entry closes whatever it widened to as well.
    pub fn entries(&self) -> BTreeSet<Vec<u8>> {
        let mut entries = self.units.clone();
        let mut tables: BTreeSet<&TableRef> = self.tables.iter().collect();
        if dependency_step::lists_rows(self.rows.values().map(BTreeSet::len).sum(), MAX_NAMED) {
            entries.extend(self.rows.iter().flat_map(|(table, rows)| rows.iter().map(move |iid| named(SUBJECT, table, Some(*iid)))));
        } else {
            tables.extend(self.rows.keys());
        }
        match dependency_step::coverage(self.any, tables.len(), MAX_NAMED) {
            Coverage::RowsOnly => {}
            Coverage::Lineage => { entries.insert(reserved(ANY)); }
            Coverage::TablesAndUnresolved => {
                entries.insert(reserved(UNRESOLVED));
                entries.extend(tables.into_iter().map(|table| named(AGGREGATE, table, None)));
            }
        }
        entries
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn iid(row: usize) -> Iid { Iid((row as u128).to_be_bytes()) }

    #[test]
    fn a_table_dependency_requires_resolution_until_the_lineage_covers_it() {
        let table = TableRef::new("public", "t");
        let mut read = Dependencies::default();
        assert!(read.entries().is_empty());
        read.aggregate(&table);
        assert_eq!(read.entries(), BTreeSet::from([reserved(UNRESOLVED), named(AGGREGATE, &table, None)]));
        assert!(matches!(entry_of(&unresolved_digest()), Dependency::Unresolved));
        assert!(matches!(entry_of(&aggregate_digest(&table)), Dependency::Named));
        read.any();
        assert_eq!(read.entries(), BTreeSet::from([reserved(ANY)]));
        assert!(matches!(entry_of(&any_digest()), Dependency::Any));
        assert!(matches!(entry_of(&withheld_digest()), Dependency::Withheld));
    }

    #[test]
    fn a_dependency_names_its_table_and_row_and_widens_past_its_bound() {
        let (one, other) = (TableRef::new("ab", "c"), TableRef::new("a", "bc"));
        assert_ne!(subject_digest(&one, iid(1)), subject_digest(&other, iid(1)));
        assert_ne!(subject_digest(&one, iid(1)), subject_digest(&one, iid(2)));
        assert_ne!(aggregate_digest(&one), aggregate_digest(&other));

        let rows = |count: usize| {
            let mut read = Dependencies::default();
            read.units([b"raw-unit".to_vec()]);
            for row in 0..count { read.row(&one, iid(row)); }
            read.entries()
        };
        assert_eq!(rows(MAX_NAMED).len(), MAX_NAMED + 1);
        assert_eq!(rows(MAX_NAMED + 1),
            BTreeSet::from([b"raw-unit".to_vec(), reserved(UNRESOLVED), named(AGGREGATE, &one, None)]));

        let mut tables = Dependencies::default();
        for table in 0..=MAX_NAMED { tables.aggregate(&TableRef::new("public", format!("t{table}"))); }
        assert_eq!(tables.entries(), BTreeSet::from([reserved(ANY)]));
    }
}
