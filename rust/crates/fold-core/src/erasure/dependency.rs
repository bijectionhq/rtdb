//! What a retained receipt depends on (`spec/erasure.allium` ReceiptsRedactWhatErasureCovers).
//!
//! A dependency is an entry of the receipt row's `_units` attachment. A raw unit stands for itself. Reserved entries name
//! what no unit can. Every carrier of an attachment names an entry by its [`KeyId`], so the unit filters, zone maps and
//! purge search cover the reserved entries unchanged.
//!
//! A closed unit stays closed, so it redacts a receipt whatever their order. Any other entry is closed only for receipts
//! ordered before the erase ([`super::LineageErasures::closes_dependency`]): a receipt decided after it read masked rows.
//! So no request may name a reserved entry as a unit ([`rtdb_storage_encoding::key_id::names_receipt_dependency`]).

use std::{collections::{BTreeMap, BTreeSet}, sync::LazyLock};

use rtdb_storage_encoding::{id::Iid, key_id::{RECEIPT_DEPENDENCY as DOMAIN, KeyId}};
use rtdb_storage_encoding::id::TableRef;
use sha2::{Digest, Sha256};

use super::{attachment_step::{self as attachment, Marker, marker_tag}, dependency_step::{self, Dependency}};

/// The rows one receipt names before they widen to their tables, and the tables before they widen to the lineage. It
/// bounds the receipt row and its record.
pub const MAX_NAMED: usize = 256;

static ANY_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| KeyId::of(&reserved(marker_tag(Marker::Lineage))).0);
static UNRESOLVED_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| KeyId::of(&reserved(marker_tag(Marker::Unresolved))).0);
static WITHHELD_DIGEST: LazyLock<[u8; 32]> = LazyLock::new(|| KeyId::of(&withheld()).0);

const NAMED_LEN: usize = DOMAIN.len() + 1 + 32;
pub(super) const RAW_SUFFIX_LEN: usize = 1 + 32;

/// Reusable SHA-256 prefix state for one table's named receipt dependencies.
#[derive(Clone)]
pub(super) struct TableHasher(Sha256);

impl TableHasher {
    pub(super) fn new(table: &TableRef) -> Self { Self(table_hasher(table)) }

    /// The `1 + 32` byte suffix following [`DOMAIN`] in the raw named dependency entry.
    pub(super) fn raw_suffix(&self, iid: Option<Iid>) -> [u8; RAW_SUFFIX_LEN] {
        let full = named_array_from_hasher(self.0.clone(), iid);
        let mut out = [0u8; RAW_SUFFIX_LEN];
        out.copy_from_slice(&full[DOMAIN.len()..]);
        out
    }

    pub(super) fn digest(&self, iid: Option<Iid>) -> [u8; 32] {
        KeyId::of(&named_array_from_hasher(self.0.clone(), iid)).0
    }
}

fn reserved(kind: u8) -> Vec<u8> { [DOMAIN, &[kind]].concat() }

fn table_hasher(table: &TableRef) -> Sha256 {
    let mut digest = Sha256::new();
    for name in [&table.schema, &table.table] {
        digest.update((name.len() as u64).to_be_bytes());
        digest.update(name.as_bytes());
    }
    digest
}

fn named_array_from_hasher(mut digest: Sha256, iid: Option<Iid>) -> [u8; NAMED_LEN] {
    if let Some(iid) = iid { digest.update(iid.0); }
    attachment::named_entry(DOMAIN, iid.is_some(), &digest.finalize().into())
}

fn named_array(table: &TableRef, iid: Option<Iid>) -> [u8; NAMED_LEN] {
    named_array_from_hasher(table_hasher(table), iid)
}

fn named(table: &TableRef, iid: Option<Iid>) -> Vec<u8> {
    named_array(table, iid).to_vec()
}

/// The entry of a decision whose own erase covers what its answer discloses: no retry ever reads the answer.
pub fn withheld() -> Vec<u8> { reserved(marker_tag(Marker::Withheld)) }

pub fn any_digest() -> [u8; 32] { *ANY_DIGEST }

pub fn unresolved_digest() -> [u8; 32] { *UNRESOLVED_DIGEST }

pub fn withheld_digest() -> [u8; 32] { *WITHHELD_DIGEST }

/// What the entry with this digest names.
pub(super) fn entry_of(digest: &[u8; 32]) -> Dependency {
    dependency_step::classify(digest, &WITHHELD_DIGEST, &UNRESOLVED_DIGEST, &ANY_DIGEST)
}

pub fn subject_digest(table: &TableRef, iid: Iid) -> [u8; 32] { KeyId::of(&named_array(table, Some(iid))).0 }

pub fn aggregate_digest(table: &TableRef) -> [u8; 32] { KeyId::of(&named_array(table, None)).0 }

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
        if let Some(rows) = self.rows.get_mut(table) {
            if attachment::insert_row(Some(rows.contains(&iid))) {
                rows.insert(iid);
            }
        } else if attachment::insert_row(None) {
            let mut rows = BTreeSet::new();
            rows.insert(iid);
            self.rows.insert(table.clone(), rows);
        }
    }

    /// A fold over rows of `table` that no bounded read lists, so an erase that names any row of it may have changed it.
    pub fn aggregate(&mut self, table: &TableRef) {
        if attachment::insert_table(self.tables.contains(table)) { self.tables.insert(table.clone()); }
    }

    /// A fold whose rows' table its carrier does not name.
    pub fn any(&mut self) { self.any = true; }

    pub fn extend(&mut self, other: Self) {
        self.units.extend(other.units);
        for (table, rows) in other.rows { self.rows.entry(table).or_default().extend(rows); }
        self.tables.extend(other.tables);
        self.any = attachment::merge_scope(self.any, other.any);
    }

    /// The attachment's entries. An erase that closes an entry closes whatever it widened to as well.
    pub fn entries(&self) -> BTreeSet<Vec<u8>> {
        let mut entries = self.units.clone();
        let rows = self.rows.values().map(BTreeSet::len).fold(0, attachment::count_rows);
        let list_rows = dependency_step::lists_rows(rows, MAX_NAMED);
        if list_rows { self.insert_rows(&mut entries); }
        if dependency_step::rows_complete(list_rows, self.tables.is_empty(), self.any) { return entries; }
        self.insert_tables(&mut entries, list_rows);
        entries
    }

    fn insert_rows(&self, entries: &mut BTreeSet<Vec<u8>>) {
        for (table, rows) in &self.rows {
            let base = table_hasher(table);
            for &iid in rows {
                entries.insert(named_array_from_hasher(base.clone(), Some(iid)).to_vec());
            }
        }
    }

    fn insert_tables(&self, entries: &mut BTreeSet<Vec<u8>>, list_rows: bool) {
        let mut tables: BTreeSet<&TableRef> = self.tables.iter().collect();
        if !list_rows {
            tables.extend(self.rows.keys());
        }
        let coverage = dependency_step::coverage(self.any, tables.len(), MAX_NAMED);
        if let Some(marker) = attachment::table_marker(&coverage) {
            entries.insert(reserved(marker_tag(marker)));
        }
        if attachment::names_tables(&coverage) {
            entries.extend(tables.into_iter().map(|table| named(table, None)));
        }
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
        assert_eq!(read.entries(), BTreeSet::from([reserved(3), named(&table, None)]));
        assert!(matches!(entry_of(&unresolved_digest()), Dependency::Unresolved));
        assert!(matches!(entry_of(&aggregate_digest(&table)), Dependency::Named));
        read.any();
        assert_eq!(read.entries(), BTreeSet::from([reserved(0)]));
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
            BTreeSet::from([b"raw-unit".to_vec(), reserved(3), named(&one, None)]));

        let mut tables = Dependencies::default();
        for table in 0..=MAX_NAMED { tables.aggregate(&TableRef::new("public", format!("t{table}"))); }
        assert_eq!(tables.entries(), BTreeSet::from([reserved(0)]));
    }

    #[test]
    fn a_named_entry_is_the_domain_its_tag_and_the_hash_of_the_framed_names() {
        let table = TableRef::new("ab", "c");
        let names = [&2u64.to_be_bytes()[..], b"ab", &1u64.to_be_bytes(), b"c"].concat();
        let entry = |tag: u8, hashed: &[u8]| [DOMAIN, &[tag], Sha256::digest(hashed).as_slice()].concat();
        assert_eq!(named(&table, None), entry(2, &names));
        assert_eq!(named(&table, Some(iid(7))), entry(1, &[&names[..], &iid(7).0].concat()));
    }

    #[test]
    fn merging_preserves_lineage_scope_and_subject_identity() {
        let table = TableRef::new("public", "t");
        let mut read = Dependencies::default();
        read.row(&table, iid(3));
        read.row(&table, iid(3));
        let mut all = Dependencies::default();
        all.any();
        read.extend(all);
        read.extend(Dependencies::default());
        assert_eq!(read.entries(), BTreeSet::from([reserved(0), named(&table, Some(iid(3)))]));
        assert_eq!(withheld(), reserved(4));
        assert_eq!(named(&table, Some(iid(3)))[DOMAIN.len()], 1);
        assert_eq!(named(&table, None)[DOMAIN.len()], 2);
        assert_eq!(attachment::count_rows(usize::MAX, 1), usize::MAX);
    }
}
