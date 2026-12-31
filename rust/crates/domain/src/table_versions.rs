//! The versions a database answers and checks (spec/writer.allium `TableVersions`): one of the catalog, one of the erases, one
//! per table, the changes that advance them, and the expectations a reader or writer states over them. The persisted fold and
//! the in-memory engine advance and check these same values; each keeps them at its retained cuts in its own way.
//!
//! No table asks for a version. Each commit that writes a table advances its version by one, and a table that no commit wrote
//! has version 0. The tables that only the engine writes have none, and the callers leave them out.
//!
//! They are RTDB's one freshness primitive: no committed position or request header stands in for a version. Each checked
//! version is a cut view whose coordinate is the version ([`crate::cut_selection::select_epoch`], Lean
//! `RTDB.Read.CutView.epochSelect`, an instance of `Logkeeper.Catalog.CutView.admitted` in `RTDB.Read.EpochView`).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod advance_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod compare_step;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod expected;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod mask;
#[allow(clippy::indexing_slicing, reason = "Verus proves every index in bounds.")]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stated_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod table_versions_w41_step;
pub use advance_step::Entry;
use advance_step::{moves_catalog, moves_erasure, moves_table, next_version};
use compare_step::all_hold;
use expected::in_force;
pub use expected::{ObservedVersions, TableExpectation, VersionChange, VersionExpectation};
pub use mask::VersionMask;
use stated_step::{carried_places, carried_version, either, is_fresh, is_well_formed};
use table_versions_w41_step::{observed_erasure, version_in_effect};

use {
    rtdb_value::error::Anomaly,
    rtdb_storage_encoding::id::TableRef,
};

/// The most tables that one expectation names.
pub const MAX_EXPECTED_TABLES: usize = 256;

/// The versions in force at one cut.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TableVersions {
    pub catalog: u64,
    pub erasure: u64,
    /// The tables that a commit wrote. A version that was given stays, also after its table is dropped.
    /// Backed by a persistent ordered map with `Arc<TableRef>` keys so leaf copy-on-write never clones table strings.
    tables: imbl::OrdMap<Arc<TableRef>, u64>,
}

impl TableVersions {
    pub fn new(catalog: u64, erasure: u64, tables: BTreeMap<TableRef, u64>) -> Self {
        Self { catalog, erasure, tables: tables.into_iter().map(|(table, version)| (Arc::new(table), version)).collect() }
    }

    /// The version of `table`, 0 where no commit wrote it by this cut.
    pub fn table(&self, table: &TableRef) -> u64 { version_in_effect(self.tables.get(table).copied()) }

    /// The tables that a commit wrote, each with its version.
    pub fn tables(&self) -> impl Iterator<Item = (&TableRef, u64)> { self.tables.iter().map(|(table, version)| (table.as_ref(), *version)) }

    /// These versions with every one that `mask` names advanced by one.
    pub fn advanced(&self, mask: &VersionMask) -> Self {
        let mut next = self.clone();
        next.advance(mask);
        next
    }

    /// These versions with every one they hold advanced by one: a restore's and a fork child's birth. A table that they do not
    /// hold was never written, so it is empty on both sides and stays at 0.
    pub fn advanced_all(&self) -> Self { self.advanced(&VersionMask::all_of(self)) }

    /// Advances every version that `mask` names by one. A table that these versions do not hold yet starts at 0.
    pub fn advance(&mut self, mask: &VersionMask) {
        self.catalog = next_version(self.catalog, mask.catalog);
        self.erasure = next_version(self.erasure, mask.erasure);
        for table in &mask.tables {
            if let Some(version) = self.tables.get_mut(table) {
                *version = next_version(*version, true);
            } else {
                self.tables.insert(Arc::new(table.clone()), next_version(0, true));
            }
        }
    }

    /// Whether the version in force is the expected one, where one is expected.
    // MAX remains observable for diagnostics, but cannot distinguish a further write.
    fn held(expected: Option<u64>, observed: u64) -> Result<bool, VersionRefusal> {
        in_force(expected, observed).ok_or_else(|| VersionRefusal::Refused(Anomaly::from_code(crate::errors::TABLE_VERSIONS_EXHAUSTED,
            "A saturated version cannot certify freshness")))
    }

    /// Whether every version that `expected` names is the one in force: the one verdict of [`Self::require`] and
    /// [`Self::check`]. It touches only the bounded requested tables and allocates nothing.
    fn holds(&self, expected: &VersionExpectation, complete_erasure: bool) -> Result<bool, VersionRefusal> {
        expected.require_complete_erasure(complete_erasure)?;
        let catalog = Self::held(expected.catalog, self.catalog)?;
        let erasure = Self::held(expected.erasure, self.erasure)?;
        let tables = all_hold(&expected.tables, |entry| Self::held(entry.version, self.table(&entry.table)))?;
        Ok(catalog && erasure && tables)
    }

    /// [`Self::check`] for a caller that needs no observation. A hit allocates none.
    pub fn require(&self, expected: &VersionExpectation, complete_erasure: bool) -> Result<(), VersionRefusal> {
        if self.holds(expected, complete_erasure)? { Ok(()) } else { self.check(expected, complete_erasure).map(drop) }
    }

    /// Checks `expected` against these versions. Every version that it names must equal the one here, refused
    /// [`VersionMismatch`] otherwise, and a hit answers the versions of every entry, in order. A table that no commit wrote has
    /// version 0, so an expectation of 0 holds for it.
    /// `complete_erasure` is whether this database's erasure version is complete (an independent root): otherwise no erasure
    /// version is observed, and an expectation of one is refused.
    pub fn check(&self, expected: &VersionExpectation, complete_erasure: bool) -> Result<ObservedVersions, VersionRefusal> {
        let holds = self.holds(expected, complete_erasure)?;
        let tables = expected.tables.iter().map(|entry| self.table(&entry.table)).collect();
        let observed = ObservedVersions { catalog: self.catalog, erasure: observed_erasure(complete_erasure, self.erasure), tables };
        if holds { return Ok(observed); }
        // Only an expected erasure version that was not observed has no answer, and `holds` refused that above.
        let changed = expected.changes(&observed).ok_or_else(|| VersionRefusal::Refused(incomplete_erasure()))?;
        Err(VersionRefusal::Mismatch(VersionMismatch { observed, changed }))
    }
}

impl VersionMask {
    pub const CATALOG_ONLY: Self = Self { catalog: true, erasure: false, tables: BTreeSet::new() };
    pub const ERASURE_ONLY: Self = Self { catalog: false, erasure: true, tables: BTreeSet::new() };

    /// The advance of every version that `versions` holds.
    pub fn all_of(versions: &TableVersions) -> Self {
        Self { catalog: true, erasure: true, tables: versions.tables.keys().map(|table| (**table).clone()).collect() }
    }

    /// Adds the changes to the catalog, erasure and table versions made by one entry.
    pub fn record(&mut self, entry: Entry, table: Option<&TableRef>) {
        self.catalog = either(self.catalog, moves_catalog(entry));
        self.erasure = either(self.erasure, moves_erasure(entry));
        if let Some(table) = table && moves_table(entry) { self.add(table); }
    }

    pub fn union(mut self, other: &Self) -> Self {
        self.catalog = either(self.catalog, other.catalog);
        self.erasure = either(self.erasure, other.erasure);
        for table in &other.tables { self.add(table); }
        self
    }

    /// The tables whose versions it advances.
    pub fn tables(&self) -> impl Iterator<Item = &TableRef> { self.tables.iter() }

    /// The versions of `self` that `other` does not name.
    pub fn without(&self, other: &Self) -> Self {
        Self {
            catalog: is_fresh(self.catalog, other.catalog),
            erasure: is_fresh(self.erasure, other.erasure),
            tables: self.tables.difference(&other.tables).cloned().collect(),
        }
    }
}

fn incomplete_erasure() -> Anomaly {
    Anomaly::from_code(crate::errors::TABLE_VERSIONS_ANCESTRY, "An expected erasure version requires an independent root")
        .with_context("feature", serde_json::Value::String("table-versions.ancestor-erasure".into()))
}

impl VersionExpectation {
    /// An expectation of the catalog, the erases and the tables, in their order; `None` when it names nothing, more than
    /// [`MAX_EXPECTED_TABLES`] tables, or one table twice.
    pub fn new(catalog: Option<u64>, erasure: Option<u64>, tables: Vec<TableExpectation>) -> Option<Self> {
        let distinct = tables.iter().map(|entry| &entry.table).collect::<BTreeSet<_>>().len();
        is_well_formed(catalog.is_some(), erasure.is_some(), tables.len(), distinct, MAX_EXPECTED_TABLES)
            .then_some(Self { catalog, erasure, tables })
    }

    /// Refuses an expected erasure version, Unsupported, on a database whose erasure version is not complete: an ancestor's
    /// mask can change it without a local commit, so only an independent root answers one.
    pub fn require_complete_erasure(&self, complete_erasure: bool) -> Result<(), VersionRefusal> {
        self.answerable(complete_erasure).ok_or_else(|| VersionRefusal::Refused(incomplete_erasure()))
    }
}

/// Why an expectation did not hold.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum VersionRefusal {
    /// It could not be checked: it named the erases on a database with ancestors or a version at its limit (Unsupported), or a
    /// cut that the history no longer reaches (CutRetired) or the head has not applied.
    Refused(Anomaly),
    Mismatch(VersionMismatch),
}

impl VersionRefusal {
    pub fn into_anomaly(self) -> Anomaly {
        match self {
            Self::Refused(anomaly) => anomaly,
            Self::Mismatch(mismatch) => mismatch.into_anomaly(),
        }
    }
}

/// An expectation that differed from the versions in force: what it observed, and what differed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VersionMismatch {
    pub observed: ObservedVersions,
    pub changed: VersionChange,
}

const MISMATCH_CONTEXT: &str = "table_versions_mismatch";

impl VersionMismatch {
    /// The refusal of a fresh write decision whose expectation differed: it is not applied, and carries this mismatch.
    pub fn into_anomaly(self) -> Anomaly {
        let Self { observed, changed } = self;
        Anomaly::from_code(crate::errors::TABLE_VERSIONS_MOVED, "The table versions differ from the expectation")
            .with_context(MISMATCH_CONTEXT, serde_json::json!({
                "catalog": observed.catalog, "erasure": observed.erasure, "tables": observed.tables,
                "changed_catalog": changed.catalog, "changed_erasure": changed.erasure, "changed_tables": changed.tables,
            }))
    }

    /// The mismatch [`VersionMismatch::into_anomaly`] carried, when `error` is that refusal.
    pub fn of_anomaly(error: &Anomaly) -> Option<Self> {
        if error.code != crate::errors::TABLE_VERSIONS_MOVED {
            return None;
        }
        let carried = error.context.get(MISMATCH_CONTEXT)?;
        // A JSON null is an erasure version that was not observed.
        let erasure = carried.get("erasure")?;
        let observed = ObservedVersions {
            catalog: carried.get("catalog")?.as_u64()?,
            erasure: carried_version(erasure.is_null(), erasure.as_u64())?,
            tables: carried.get("tables")?.as_array()?.iter().map(serde_json::Value::as_u64).collect::<Option<Vec<_>>>()?,
        };
        let changed = VersionChange {
            catalog: carried.get("changed_catalog")?.as_bool()?,
            erasure: carried.get("changed_erasure")?.as_bool()?,
            tables: carried_places(&carried.get("changed_tables")?.as_array()?.iter().map(serde_json::Value::as_u64).collect::<Vec<_>>())?,
        };
        Some(Self { observed, changed })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn table(name: &str) -> TableRef { TableRef::new("app", name) }

    fn entry(name: &str, version: Option<u64>) -> TableExpectation { TableExpectation { table: table(name), version } }

    #[test]
    fn a_check_answers_every_table_and_a_mismatch_names_exactly_the_changed_ones() {
        let versions = TableVersions::default()
            .advanced(&VersionMask::CATALOG_ONLY.union(&VersionMask::table(table("grants"))))
            .advanced(&VersionMask::table(table("control")));

        let hit = VersionExpectation::new(Some(1), None, vec![
            entry("grants", Some(1)), entry("control", None), entry("unwritten", Some(0)), entry("unseen", None),
        ]).unwrap();
        assert_eq!(versions.check(&hit, true), Ok(ObservedVersions { catalog: 1, erasure: Some(0), tables: vec![1, 1, 0, 0] }),
            "a table that no commit wrote has version 0");
        assert_eq!(versions.require(&hit, true), Ok(()));
        assert_eq!(versions.check(&hit, false).unwrap().erasure, None, "a database with ancestors observes no erasure version");

        let stale = VersionExpectation::new(Some(0), Some(0), vec![
            entry("control", Some(1)), entry("grants", Some(0)), entry("unwritten", Some(3)), entry("unseen", None),
        ]).unwrap();
        let Err(VersionRefusal::Mismatch(mismatch)) = versions.check(&stale, true) else { panic!("a stale expectation mismatches") };
        assert_eq!(mismatch.changed, VersionChange { catalog: true, erasure: false, tables: vec![1, 2] });
        assert_eq!(VersionMismatch::of_anomaly(&mismatch.clone().into_anomaly()), Some(mismatch));

        assert!(VersionExpectation::new(None, None, vec![]).is_none());
        assert!(VersionExpectation::new(None, None, vec![entry("grants", Some(0)), entry("grants", None)]).is_none());
        let named = |count: usize| VersionExpectation::new(None, None, (0..count).map(|at| entry(&format!("t{at}"), None)).collect());
        assert!(named(MAX_EXPECTED_TABLES).is_some());
        assert!(named(MAX_EXPECTED_TABLES + 1).is_none());
    }

    #[test]
    fn defaults_neither_check_nor_advance_a_version() {
        let expected = VersionExpectation::default();
        assert!(!expected.checks());
        assert!(expected.tables().is_empty());
        let observed = ObservedVersions { catalog: 7, erasure: None, tables: vec![] };
        let change = VersionChange::default();
        assert!(change.is_empty());
        assert_eq!(expected.changes(&observed), Some(change));

        let held = TableVersions::new(7, 3, BTreeMap::from([(table("grants"), 2)]));
        let mut mask = VersionMask::default();
        assert!(mask.is_empty());
        assert_eq!(held.advanced(&mask), held);
        mask.add(&table("grants"));
        assert_eq!(held.advanced(&mask), held.advanced(&VersionMask::table(table("grants"))));
    }

    #[test]
    fn one_commit_advances_a_table_once_however_many_rows_it_writes() {
        let mut mask = VersionMask::default();
        for wrote in [Entry::Row, Entry::Erases, Entry::Unnamed, Entry::Defines] { mask.record(wrote, Some(&table("grants"))); }
        for quiet in [Entry::Keeps, Entry::Places, Entry::Closes] { mask.record(quiet, Some(&table("control"))); }
        mask.record(Entry::Row, None);
        assert_eq!(mask.tables().collect::<Vec<_>>(), [&table("grants")]);
        let versions = TableVersions::default().advanced(&mask);
        assert_eq!((versions.table(&table("grants")), versions.table(&table("control"))), (1, 0));
    }

    #[test]
    fn a_restore_advances_every_version_that_is_held() {
        let held = TableVersions::default()
            .advanced(&VersionMask::table(table("grants")))
            .advanced(&VersionMask::table(table("grants")).union(&VersionMask::table(table("control"))));
        let restored = held.advanced_all();
        assert_eq!((restored.catalog, restored.erasure), (1, 1));
        assert_eq!(restored.tables().collect::<Vec<_>>(), [(&table("control"), 2), (&table("grants"), 3)]);
        assert_eq!(restored.table(&table("unwritten")), 0);
    }

    #[test]
    fn a_version_at_its_limit_certifies_nothing() {
        let almost = TableVersions::new(0, 0, BTreeMap::from([(table("grants"), u64::MAX - 1)]));
        let expected = |version| VersionExpectation::new(None, None, vec![entry("grants", version)]).unwrap();
        assert_eq!(almost.require(&expected(Some(u64::MAX - 1)), true), Ok(()));
        let limit = almost.advanced_all().advanced_all();
        assert_eq!(limit.check(&expected(None), true).unwrap().tables, [u64::MAX]);
        let Err(VersionRefusal::Refused(refusal)) = limit.require(&expected(Some(u64::MAX)), true) else { panic!("saturated") };
        assert_eq!(refusal.code, crate::errors::TABLE_VERSIONS_EXHAUSTED);
    }

    #[test]
    fn only_an_independent_root_answers_an_expected_erasure_version() {
        let erasure = VersionExpectation::new(None, Some(0), vec![]).unwrap();
        assert_eq!(erasure.require_complete_erasure(true), Ok(()));
        let Err(VersionRefusal::Refused(refusal)) = erasure.require_complete_erasure(false) else { panic!("an incomplete erasure version") };
        assert_eq!(refusal.code, crate::errors::TABLE_VERSIONS_ANCESTRY);
        assert_eq!(VersionExpectation::new(Some(0), None, vec![]).unwrap().require_complete_erasure(false), Ok(()));
    }
}
