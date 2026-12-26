//! The one way to taint files for a rewrite: an erase steps a table's `last_erase`, which taints the files admitted
//! before it. Its taints come with the erase ledger entry they owe.

use std::collections::{BTreeMap, BTreeSet};

use rtdb_fold_core::erasure::EraseMark;
use rtdb_index::kept_total::KeptTotalIdentity;
use rtdb_typed::held_losses::HeldLosses;
use rtdb_value::{id::{Iid, TableRef}, timestamp::Timestamp, coord::Version};

use super::CatalogEvent;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod owed;
pub use owed::{Erase, OwedErase};
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod taint_step;

/// One table's step of `last_erase` to `at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taint {
    table: TableRef,
    at: Version,
}

/// What an erase at `at` removed and closed. The ledger owes an entry for it once its receipt states the legal deadline
/// ([`Self::due`]).
#[must_use = "a table tainted by an erase can only be rewritten once its ledger entry is written"]
#[derive(Clone, Debug, PartialEq)]
pub struct ErasedRows {
    at: Version,
    /// The erase's admission time: every version of a subject ordered at or below it and its erase's ordinal is erased.
    t_e: Timestamp,
    erased: Vec<(TableRef, Iid, u64)>,
    /// The versions an erase by unit erased exactly, each by its system time and event ordinal.
    versions: Vec<(TableRef, Iid, EraseMark)>,
    /// The units an erase by unit closed, each by its digest (`rtdb_value::unit_digest::UnitDigest`): what every database
    /// of its fork family refuses a later write of.
    units: Vec<[u8; 32]>,
    /// The family erases a fork family member's resolution resolves, each by its issuer and position.
    resolves: Vec<([u8; 16], u64)>,
}

/// The erase ledger entry an erase at `at` owes: its admission time and the subjects it removed from each table, each
/// with the event ordinal of its erase there, which its writer writes before the erase is acknowledged, so that a
/// rewrite witnessing the erase can mask it and the erase job can find what it reached in every descendant.
#[must_use = "a table tainted by an erase can only be rewritten once its ledger entry is written"]
#[derive(Clone, Debug, PartialEq)]
pub struct OwedNotice {
    rows: ErasedRows,
    /// The legal deadline its receipt stated.
    erase_by: Timestamp,
    /// When it was asked for, where its submit said so.
    requested_at: Option<Timestamp>,
    /// Whether later records name the rows of the units it closes.
    rows_owed: bool,
    /// The erase by unit whose rows it names in part, by its issuer and position.
    part_of: Option<([u8; 16], u64)>,
    kept_totals: BTreeSet<KeptTotalIdentity>,
    purged_generations: rtdb_value::unit_digest::PurgedGenerations,
    custody_edep: Option<u64>,
    erase_ordinals: BTreeSet<u32>,
    /// What each of the record's erases took from the holds, by its operation.
    held_losses: BTreeMap<u32, HeldLosses>,
    /// The place of each row the record's erases name, by its keyed digest.
    places: BTreeSet<(TableRef, Iid)>,
}

impl ErasedRows {
    /// The notice of this erase, whose receipt stated the legal deadline `erase_by`, asked for at `requested_at`.
    pub fn due(self, erase_by: Timestamp, requested_at: Option<Timestamp>) -> OwedNotice {
        OwedNotice {
            rows: self, erase_by, requested_at, rows_owed: taint_step::leaves_rows_at_first(), part_of: None,
            kept_totals: BTreeSet::new(), purged_generations: Default::default(), custody_edep: None,
            erase_ordinals: BTreeSet::new(), held_losses: BTreeMap::new(), places: BTreeSet::new(),
        }
    }

    /// `owed`, what an erase at `at` admitted at `t_e` removed, owing an entry for a fork family member's resolution of
    /// each family erase of `resolved` too, by issuer and position, with the units each closed: a member whose own
    /// history held no version carrying them still owes the entry, which records that it resolved the erase.
    pub fn with_resolution(owed: Option<Self>, at: Version, t_e: Timestamp, resolved: Vec<(([u8; 16], u64), Vec<[u8; 32]>)>) -> Option<Self> {
        if taint_step::adds_nothing(resolved.len()) { return owed; }
        let mut owed = taint_step::entry_over(owed, Self::empty(at, t_e));
        for (erase, units) in resolved {
            owed.resolves.push(erase);
            owed.units.extend(units);
        }
        Some(owed)
    }

    fn empty(at: Version, t_e: Timestamp) -> Self {
        Self { at, t_e, erased: Vec::new(), versions: Vec::new(), units: Vec::new(), resolves: Vec::new() }
    }

    /// `owed`, what an erase at `at` admitted at `t_e` removed, owing an entry for the `units` an erase by unit closed
    /// too: an erase that reached no version owes one for its units alone. Taints no table: a closure rewrites no file.
    pub fn with_units(owed: Option<Self>, at: Version, t_e: Timestamp, units: Vec<[u8; 32]>) -> Option<Self> {
        if taint_step::adds_nothing(units.len()) { return owed; }
        let mut owed = taint_step::entry_over(owed, Self::empty(at, t_e));
        owed.units = units;
        Some(owed)
    }

    /// `owed`, what an erase at `at` admitted at `t_e` removed, owing an entry for the exact `versions` an erase by unit
    /// erased too, with a taint of each table they lie in that `owed` does not taint already.
    pub fn with_versions(
        owed: Option<Self>, at: Version, t_e: Timestamp, versions: Vec<(TableRef, Iid, EraseMark)>,
    ) -> (Vec<CatalogEvent>, Option<Self>) {
        if taint_step::adds_nothing(versions.len()) { return (Vec::new(), owed); }
        let tainted: BTreeSet<&TableRef> = owed.iter().flat_map(|owed| owed.erased.iter().map(|(table, _, _)| table)).collect();
        let tables: BTreeSet<TableRef> = versions.iter().map(|(table, _, _)| table).filter(|table| taint_step::taints_anew(tainted.contains(table))).cloned().collect();
        let mut owed = taint_step::entry_over(owed, Self::empty(at, t_e));
        owed.versions = versions;
        (Taint::of_each(tables, at), Some(owed))
    }
}

impl OwedNotice {
    pub fn erase_ordinals(&self) -> &BTreeSet<u32> { &self.erase_ordinals }

    pub fn with_erase_ordinals(mut self, ordinals: BTreeSet<u32>) -> Self {
        self.erase_ordinals = ordinals;
        self
    }

    pub fn held_losses(&self) -> &BTreeMap<u32, HeldLosses> { &self.held_losses }

    pub fn with_held_losses(mut self, losses: BTreeMap<u32, HeldLosses>) -> Self {
        self.held_losses = losses;
        self
    }

    pub fn places(&self) -> &BTreeSet<(TableRef, Iid)> { &self.places }

    pub fn with_places(mut self, places: BTreeSet<(TableRef, Iid)>) -> Self {
        self.places = places;
        self
    }

    pub fn at(&self) -> Version { self.rows.at }

    pub fn t_e(&self) -> Timestamp { self.rows.t_e }
    pub fn erase_by(&self) -> Timestamp { self.erase_by }
    pub fn requested_at(&self) -> Option<Timestamp> { self.requested_at }

    pub fn erased(&self) -> &[(TableRef, Iid, u64)] { &self.rows.erased }
    pub fn versions(&self) -> &[(TableRef, Iid, EraseMark)] { &self.rows.versions }
    pub fn units(&self) -> &[[u8; 32]] { &self.rows.units }
    pub fn custody_edep(&self) -> Option<u64> { self.custody_edep }

    pub fn with_custody_edep(mut self, cover: Option<u64>) -> Self {
        self.custody_edep = cover;
        self
    }

    pub fn resolves(&self) -> &[([u8; 16], u64)] { &self.rows.resolves }
    pub fn rows_owed(&self) -> bool { self.rows_owed }
    pub fn part_of(&self) -> Option<([u8; 16], u64)> { self.part_of }

    /// This notice of an erase that names its rows in parts: `rows_owed` where it left rows to later records, `part_of` where it
    /// names some rows of an earlier erase and leaves the rest to a later record.
    pub fn in_parts(self, rows_owed: bool, part_of: Option<([u8; 16], u64)>) -> Self { Self { rows_owed, part_of, ..self } }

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
}

impl Erase<OwedNotice> {
    /// The erase before this one that owed an entry, where the state that folded this one folded that one too. A mark over this
    /// erase is refused until it reached that one, whose notice nobody holds any more.
    pub fn after(&self) -> Option<Version> { self.after.map(Version) }

    /// The newest erase that the head before this one still named, which may be older than the state that folded this one. It
    /// says what the ledger has to hold, and not that the mark reached it.
    pub fn before(&self) -> Option<Version> { self.before.map(Version) }
}

impl std::ops::Deref for Erase<OwedNotice> {
    type Target = OwedNotice;

    fn deref(&self) -> &OwedNotice { &self.what }
}

impl OwedErase<OwedNotice> {
    /// The notice of the newest erase folded, with its place among the others.
    pub fn notice(&self) -> Option<&Erase<OwedNotice>> { self.newest() }
}

impl Taint {
    pub fn table(&self) -> &TableRef { &self.table }
    pub fn at(&self) -> Version { self.at }

    /// The taints of an erase at `at` of `erased`, each subject with its erase's ordinal, one per table it removed a
    /// subject from, with what the ledger owes an entry for.
    pub fn erased(at: Version, t_e: Timestamp, erased: Vec<(TableRef, Iid, u64)>) -> (Vec<CatalogEvent>, Option<ErasedRows>) {
        let tables: BTreeSet<TableRef> = erased.iter().map(|(table, _, _)| table.clone()).collect();
        let owed = taint_step::owed_where(erased.len(), ErasedRows { erased, ..ErasedRows::empty(at, t_e) });
        (Self::of_each(tables, at), owed)
    }

    /// One taint at `at` for each of `tables`.
    fn of_each(tables: BTreeSet<TableRef>, at: Version) -> Vec<CatalogEvent> {
        tables.into_iter().map(|table| CatalogEvent::Erase(Self { table, at })).collect()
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
        assert_eq!(owed, Some(ErasedRows { erased: erased.clone(), ..ErasedRows::empty(Version(7), Timestamp(70)) }));
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (more, exact) = ErasedRows::with_versions(owed, Version(7), Timestamp(70), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version), (TableRef::new("public", "tags"), Iid([5; 16]), version)]);
        assert_eq!(more, [CatalogEvent::Erase(Taint { table: TableRef::new("public", "tags"), at: Version(7) })], "a table the erase tainted already is not tainted twice");
        assert_eq!(exact.unwrap().versions.len(), 2);
        assert_eq!(Taint::erased(Version(7), Timestamp(70), Vec::new()), (Vec::new(), None));

        let notice = |at| ErasedRows::empty(Version(at), Timestamp(70)).due(Timestamp(100), None);
        let mut owed = OwedErase::none();
        assert!(owed.apply(7, None, notice(7)));
        assert!(owed.apply(9, Some(7), notice(9)));
        assert!(!owed.apply(9, None, notice(9)) && !owed.apply(8, None, notice(8)), "no position is folded twice or late");
        let newest = owed.notice().unwrap();
        assert_eq!((newest.at(), newest.after(), newest.before()), (Version(9), Some(Version(7)), Some(Version(7))));
    }

    #[test]
    fn an_erase_by_unit_owes_its_closed_units_even_where_it_reached_no_version() {
        let alone = ErasedRows::with_units(None, Version(9), Timestamp(90), vec![[1; 32]]).expect("a closure alone owes an entry");
        assert_eq!((alone.at, alone.t_e, &alone.units[..]), (Version(9), Timestamp(90), &[[1; 32]][..]));
        assert!(alone.erased.is_empty() && alone.versions.is_empty());
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (_, exact) = ErasedRows::with_versions(None, Version(9), Timestamp(90), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version)]);
        let both = ErasedRows::with_units(exact, Version(9), Timestamp(90), vec![[1; 32], [2; 32]]).unwrap();
        assert_eq!((both.versions.len(), both.units.len()), (1, 2));
        assert_eq!(ErasedRows::with_units(None, Version(9), Timestamp(90), Vec::new()), None, "no closure, no entry");
    }

    #[test]
    fn a_members_resolution_owes_its_entry_even_where_its_own_history_held_no_carrying_version() {
        let root = [1; 16];
        let alone = ErasedRows::with_resolution(None, Version(12), Timestamp(120), vec![((root, 4), vec![[7; 32]])])
            .expect("a resolution owes its entry");
        assert_eq!((&alone.resolves[..], &alone.units[..]), (&[(root, 4)][..], &[[7; 32]][..]));
        assert!(alone.versions.is_empty() && alone.erased.is_empty());
        let version = EraseMark { time: Timestamp(40), version: 0, ordinal: 2 };
        let (_, exact) = ErasedRows::with_versions(None, Version(12), Timestamp(120), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version)]);
        let both = ErasedRows::with_resolution(exact, Version(12), Timestamp(120), vec![((root, 4), vec![[7; 32]])]).unwrap();
        assert_eq!((both.versions.len(), both.resolves.len()), (1, 1));
        assert_eq!(ErasedRows::with_resolution(None, Version(12), Timestamp(120), Vec::new()), None);
    }
}
