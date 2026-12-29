//! What a caller expects of the versions, and which of them differ from what was observed.
//!
//! `verification/verus/table_versions` mounts this file.

#![allow(unexpected_cfgs)]

use super::compare_step::{Compared, compare};
use {crate::cut_selection::{CutSelection, select_epoch}, rtdb_storage_encoding::id::TableRef};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One entry of an expectation: a table, and the version that it must have. Without a version the entry observes the table
/// and checks nothing.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct TableExpectation {
    pub table: TableRef,
    pub version: Option<u64>,
}

/// What a caller expects of the versions that a read or a fresh write decision is judged under: each version it names must
/// be the one in force. A table that no commit wrote has version 0.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct VersionExpectation {
    pub catalog: Option<u64>,
    pub erasure: Option<u64>,
    pub(super) tables: Vec<TableExpectation>,
}

/// The versions that a checked expectation observed: that of the catalog and of the erases, and one per table in its order.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ObservedVersions {
    pub catalog: u64,
    /// `None` on a database with ancestors, whose erasure version an ancestor's mask can change without a local commit.
    pub erasure: Option<u64>,
    pub tables: Vec<u64>,
}

/// The versions of an expectation that differed: that of the catalog, that of the erases, and the places of the tables.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct VersionChange {
    pub catalog: bool,
    pub erasure: bool,
    pub tables: Vec<u32>,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The caller names a version and another one was observed.
pub open spec fn moved(expected: Option<u64>, observed: Option<u64>) -> bool {
    expected is Some && observed is Some && expected != observed
}

/// The caller names a version and none was observed.
pub open spec fn unseen(expected: Option<u64>, observed: Option<u64>) -> bool { expected is Some && observed is None }

pub open spec fn entry_moved(entries: Seq<TableExpectation>, observed: Seq<u64>, i: int) -> bool {
    moved(entries[i].version, Some(observed[i]))
}

pub open spec fn aligned(expected: VersionExpectation, observed: ObservedVersions) -> bool {
    &&& expected.entries().len() == observed.tables@.len()
    &&& !unseen(expected.erasure_named(), observed.erasure)
}

/// The first `upto` entries that moved are the ones listed, each once and in their order.
pub open spec fn lists(entries: Seq<TableExpectation>, observed: Seq<u64>, listed: Seq<u32>, upto: int) -> bool {
    &&& forall|i: int| 0 <= i < upto && #[trigger] entry_moved(entries, observed, i) ==> listed.contains(i as u32)
    &&& forall|k: int| 0 <= k < listed.len() ==> (#[trigger] listed[k]) < upto && entry_moved(entries, observed, listed[k] as int)
    &&& forall|j: int, k: int| 0 <= j < k < listed.len() ==> #[trigger] listed[j] < #[trigger] listed[k]
}

impl VersionExpectation {
    pub closed spec fn entries(self) -> Seq<TableExpectation> { self.tables@ }

    /// The version of the catalog that the caller names. A public contract can't read a field of a type that has a private one.
    pub closed spec fn catalog_named(self) -> Option<u64> { self.catalog }

    pub closed spec fn erasure_named(self) -> Option<u64> { self.erasure }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for VersionExpectation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.catalog_named() is None, out.erasure_named() is None, out.entries().len() == 0,
    ))]
    fn default() -> Self { Self { catalog: None, erasure: None, tables: Vec::new() } }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for VersionChange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out.catalog, !out.erasure, out.tables@.len() == 0))]
    fn default() -> Self { Self { catalog: false, erasure: false, tables: Vec::new() } }
}

/// Whether the version in force is the expected one, where one is expected. `None` when the version in force is at its limit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == Some(true) <==> expected is None || (expected == Some(observed) && observed < u64::MAX),
    out is None <==> expected is Some && observed == u64::MAX,
))]
pub(super) fn in_force(expected: Option<u64>, observed: u64) -> Option<bool> {
    match compare(expected, observed) {
        Compared::Holds => Some(true),
        Compared::Moved => Some(false),
        Compared::Exhausted => None,
    }
}

/// Whether the observed version is another one than the expected, `None` where one is expected and none was observed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is None <==> unseen(expected, observed),
    out matches Some(differs) ==> differs == moved(expected, observed),
))]
fn differs(expected: Option<u64>, observed: Option<u64>) -> Option<bool> {
    let Some(want) = expected else { return Some(false); };
    let Some(have) = observed else { return None; };
    Some(!matches!(select_epoch(want, have), CutSelection::Admitted))
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VersionExpectation {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out@ == self.entries()))]
    pub fn tables(&self) -> &[TableExpectation] { self.tables.as_slice() }

    /// Reconstructs the exact changed entries from an aligned observation.
    /// An erasure version that was expected and not observed is unsupported, never evidence of a change.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.entries().len() <= u32::MAX ==> out.is_some() == aligned(*self, *observed),
        self.entries().len() <= u32::MAX ==> (out matches Some(change) ==>
            change.catalog == moved(self.catalog_named(), Some(observed.catalog))
            && change.erasure == moved(self.erasure_named(), observed.erasure)
            && lists(self.entries(), observed.tables@, change.tables@, self.entries().len() as int)),
    ))]
    pub fn changes(&self, observed: &ObservedVersions) -> Option<VersionChange> {
        if self.tables.len() != observed.tables.len() || self.tables.len() > u32::MAX as usize { return None; }
        let catalog = differs(self.catalog, Some(observed.catalog))?;
        let erasure = differs(self.erasure, observed.erasure)?;
        let mut tables: Vec<u32> = Vec::new();
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.tables@.len(), self.tables@.len() == observed.tables@.len(), self.tables@.len() <= u32::MAX,
                self.entries() == self.tables@,
                lists(self.entries(), observed.tables@, tables@, at as int),
            decreases self.tables@.len() - at,
        ))]
        while at < self.tables.len() {
            #[cfg(verus_keep_ghost)]
            proof_decl! { let ghost before = tables@; }
            if differs(self.tables[at].version, Some(observed.tables[at]))? {
                tables.push(at as u32);
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(tables@[before.len() as int] == at as u32);
                    assert forall|i: int| 0 <= i < at + 1 && #[trigger] entry_moved(self.entries(), observed.tables@, i)
                        implies tables@.contains(i as u32) by {
                        if i < at {
                            let k = choose|k: int| 0 <= k < before.len() && before[k] == i as u32;
                            assert(tables@[k] == i as u32);
                        }
                    }
                }
            }
            at += 1;
        }
        Some(VersionChange { catalog, erasure, tables })
    }

    /// Whether it checks a version. One that checks none only observes, and no version can refuse it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.catalog_named() is Some || self.erasure_named() is Some
            || exists|i: int| 0 <= i < self.entries().len() && (#[trigger] self.entries()[i]).version is Some),
    ))]
    pub fn checks(&self) -> bool {
        if self.catalog.is_some() || self.erasure.is_some() { return true; }
        let mut at: usize = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                at <= self.tables@.len(), self.entries() == self.tables@,
                forall|i: int| 0 <= i < at ==> (#[trigger] self.entries()[i]).version is None,
            decreases self.tables@.len() - at,
        ))]
        while at < self.tables.len() {
            if self.tables[at].version.is_some() {
                #[cfg(verus_keep_ghost)]
                proof! { assert(self.entries()[at as int].version is Some); }
                return true;
            }
            at += 1;
        }
        false
    }

    /// `Some` unless it expects an erasure version of a database whose erasure version is not complete.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is None <==> self.erasure is Some && !complete_erasure))]
    pub(super) fn answerable(&self, complete_erasure: bool) -> Option<()> {
        if self.erasure.is_none() || complete_erasure { Some(()) } else { None }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl VersionChange {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (!self.catalog && !self.erasure && self.tables@.len() == 0)))]
    pub fn is_empty(&self) -> bool { !self.catalog && !self.erasure && self.tables.is_empty() }
}
