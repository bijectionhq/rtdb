//! The one way to taint files for a rewrite: an erase steps a table's `last_erase`, which taints the files admitted
//! before it. Its taints come with the erase ledger entry they owe.

use std::collections::BTreeSet;

use rtdb_fold_core::erasure::EraseMark;
use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_value::{id::{Iid, TableRef}, timestamp::Timestamp, coord::Version};

use super::CatalogEvent;

/// One table's step of `last_erase` to `at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taint {
    table: TableRef,
    at: Version,
}

/// The erase ledger entry an erase at `at` owes: its admission time and the subjects it removed from each table, each
/// with the event ordinal of its erase there, which its writer writes before the erase is acknowledged, so that a
/// rewrite witnessing the erase can mask it and the erase job can find what it reached in every descendant.
#[must_use = "a table tainted by an erase can only be rewritten once its ledger entry is written"]
#[derive(Clone, Debug, PartialEq)]
pub struct OwedNotice {
    at: Version,
    /// The erase's admission time: every version of a subject ordered at or below it and its erase's ordinal is erased.
    t_e: Timestamp,
    erased: Vec<(TableRef, Iid, u64)>,
    /// The versions an erase by unit erased exactly, each by its system time and event ordinal.
    versions: Vec<(TableRef, Iid, EraseMark)>,
    /// The units an erase by unit closed, each by its digest (`rtdb_value::unit_digest::UnitDigest`): what every database
    /// of its fork family refuses a later write of.
    units: Vec<[u8; 32]>,
    anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>,
    /// The family erases a fork family member's resolution resolves, each by its issuer and position.
    resolves: Vec<([u8; 16], u64)>,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    edep_stamp: Option<u64>,
    edep_cover: Option<rtdb_history::edep::EdepCoverStamp>,
}

impl OwedNotice {
    pub fn at(&self) -> Version { self.at }
    pub fn t_e(&self) -> Timestamp { self.t_e }
    pub fn erased(&self) -> &[(TableRef, Iid, u64)] { &self.erased }
    pub fn versions(&self) -> &[(TableRef, Iid, EraseMark)] { &self.versions }
    pub fn units(&self) -> &[[u8; 32]] { &self.units }
    pub fn anchors(&self) -> &BTreeSet<rtdb_value::unit_digest::UnitAnchorKey> { &self.anchors }
    pub fn edep_stamp(&self) -> Option<u64> { self.edep_stamp }

    pub fn edep_cover(&self) -> Option<&rtdb_history::edep::EdepCoverStamp> { self.edep_cover.as_ref() }

    pub fn with_edep_cover(mut self, cover: Option<rtdb_history::edep::EdepCoverStamp>) -> Self {
        self.edep_cover = cover;
        self
    }

    pub fn with_edep_stamp(mut self, stamp: Option<u64>) -> Self {
        self.edep_stamp = stamp;
        self
    }

    pub fn with_anchors(mut self, anchors: BTreeSet<rtdb_value::unit_digest::UnitAnchorKey>) -> Self {
        self.anchors = anchors;
        self
    }

    pub fn resolves(&self) -> &[([u8; 16], u64)] { &self.resolves }
    pub fn kept_totals(&self) -> &BTreeSet<KeptTotalIdentity> { &self.kept_totals }

    pub fn purged_generations(&self) -> &rtdb_value::unit_digest::PurgedGenerations { &self.purged_generations }

    pub fn with_purged_generations(mut self, purged: rtdb_value::unit_digest::PurgedGenerations) -> Self {
        self.purged_generations = purged;
        self
    }

    pub fn with_kept_totals(mut self, totals: BTreeSet<KeptTotalIdentity>) -> Self {
        self.kept_totals = totals;
        self
    }

    /// `owed`, the notice of an erase at `at` admitted at `t_e`, owing an entry for a fork family member's resolution of
    /// each family erase of `resolved` too, by issuer and position, with the units each closed: a member whose own
    /// history held no version carrying them still owes the entry, which records that it resolved the erase.
    pub fn with_resolution(owed: Option<Self>, at: Version, t_e: Timestamp, resolved: Vec<(([u8; 16], u64), Vec<[u8; 32]>)>) -> Option<Self> {
        if resolved.is_empty() { return owed; }
        let mut owed = owed.unwrap_or(Self::empty(at, t_e));
        for (erase, units) in resolved {
            owed.resolves.push(erase);
            owed.units.extend(units);
        }
        Some(owed)
    }

    fn empty(at: Version, t_e: Timestamp) -> Self {
        Self { at, t_e, erased: Vec::new(), versions: Vec::new(), units: Vec::new(), anchors: BTreeSet::new(), resolves: Vec::new(), kept_totals: BTreeSet::new(), purged_generations: Default::default(), edep_stamp: None, edep_cover: None }
    }

    /// `owed`, the notice of an erase at `at` admitted at `t_e`, owing an entry for the `units` an erase by unit closed
    /// too: an erase that reached no version owes one for its units alone. Taints no table: a closure rewrites no file.
    pub fn with_units(owed: Option<Self>, at: Version, t_e: Timestamp, units: Vec<[u8; 32]>) -> Option<Self> {
        if units.is_empty() { return owed; }
        let mut owed = owed.unwrap_or(Self::empty(at, t_e));
        owed.units = units;
        Some(owed)
    }

    /// `owed`, the notice of an erase at `at` admitted at `t_e`, owing an entry for the exact `versions` an erase by unit
    /// erased too, with a taint of each table they lie in that `owed` does not taint already.
    pub fn with_versions(
        owed: Option<Self>, at: Version, t_e: Timestamp, versions: Vec<(TableRef, Iid, EraseMark)>,
    ) -> (Vec<CatalogEvent>, Option<Self>) {
        if versions.is_empty() { return (Vec::new(), owed); }
        let tainted: BTreeSet<&TableRef> = owed.iter().flat_map(|owed| owed.erased.iter().map(|(table, _, _)| table)).collect();
        let tables: BTreeSet<TableRef> = versions.iter().map(|(table, _, _)| table).filter(|table| !tainted.contains(table)).cloned().collect();
        let taints = tables.into_iter().map(|table| CatalogEvent::Erase(Taint { table, at })).collect();
        let mut owed = owed.unwrap_or(Self::empty(at, t_e));
        owed.versions = versions;
        (taints, Some(owed))
    }
}

impl Taint {
    pub fn table(&self) -> &TableRef { &self.table }
    pub fn at(&self) -> Version { self.at }

    /// The taints of an erase at `at` of `erased`, each subject with its erase's ordinal, one per table it removed a
    /// subject from, with the notice naming them.
    pub fn erased(at: Version, t_e: Timestamp, erased: Vec<(TableRef, Iid, u64)>) -> (Vec<CatalogEvent>, Option<OwedNotice>) {
        if erased.is_empty() { return (Vec::new(), None); }
        let tables: BTreeSet<TableRef> = erased.iter().map(|(table, _, _)| table.clone()).collect();
        let taints = tables.into_iter().map(|table| CatalogEvent::Erase(Taint { table, at })).collect();
        (taints, Some(OwedNotice { erased, ..OwedNotice::empty(at, t_e) }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_erase_taints_each_table_it_erased_from_once_and_owes_the_notice_naming_its_rows() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let erased = vec![(docs.clone(), Iid([1; 16]), 0), (notes.clone(), Iid([2; 16]), 1), (docs.clone(), Iid([3; 16]), 2)];
        let (taints, owed) = Taint::erased(Version(7), Timestamp(70), erased.clone());
        assert_eq!(taints, [docs, notes].map(|table| CatalogEvent::Erase(Taint { table, at: Version(7) })));
        assert_eq!(owed, Some(OwedNotice { erased: erased.clone(), ..OwedNotice::empty(Version(7), Timestamp(70)) }));
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (more, exact) = OwedNotice::with_versions(owed, Version(7), Timestamp(70), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version), (TableRef::new("public", "tags"), Iid([5; 16]), version)]);
        assert_eq!(more, [CatalogEvent::Erase(Taint { table: TableRef::new("public", "tags"), at: Version(7) })], "a table the erase tainted already is not tainted twice");
        assert_eq!(exact.unwrap().versions().len(), 2);
        assert_eq!(Taint::erased(Version(7), Timestamp(70), Vec::new()), (Vec::new(), None));
    }

    #[test]
    fn an_erase_by_unit_owes_its_closed_units_even_where_it_reached_no_version() {
        let alone = OwedNotice::with_units(None, Version(9), Timestamp(90), vec![[1; 32]]).expect("a closure alone owes an entry");
        assert_eq!((alone.at(), alone.t_e(), alone.units()), (Version(9), Timestamp(90), &[[1; 32]][..]));
        assert!(alone.erased().is_empty() && alone.versions().is_empty());
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (_, exact) = OwedNotice::with_versions(None, Version(9), Timestamp(90), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version)]);
        let both = OwedNotice::with_units(exact, Version(9), Timestamp(90), vec![[1; 32], [2; 32]]).unwrap();
        assert_eq!((both.versions().len(), both.units().len()), (1, 2));
        assert_eq!(OwedNotice::with_units(None, Version(9), Timestamp(90), Vec::new()), None, "no closure, no entry");
    }

    #[test]
    fn a_members_resolution_owes_its_entry_even_where_its_own_history_held_no_carrying_version() {
        let root = [1; 16];
        let alone = OwedNotice::with_resolution(None, Version(12), Timestamp(120), vec![((root, 4), vec![[7; 32]])])
            .expect("a resolution owes its entry");
        assert_eq!((alone.resolves(), alone.units()), (&[(root, 4)][..], &[[7; 32]][..]));
        assert!(alone.versions().is_empty() && alone.erased().is_empty());
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (_, exact) = OwedNotice::with_versions(None, Version(12), Timestamp(120), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version)]);
        let both = OwedNotice::with_resolution(exact, Version(12), Timestamp(120), vec![((root, 4), vec![[7; 32]])]).unwrap();
        assert_eq!((both.versions().len(), both.resolves().len()), (1, 1));
        assert_eq!(OwedNotice::with_resolution(None, Version(12), Timestamp(120), Vec::new()), None);
    }
}
