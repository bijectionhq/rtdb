//! The erases a database reads under (IDEAL §4): those in its own erase ledger and in its lineage's, each ancestor's and
//! each lost incarnation's it succeeds, issued before or after the fork alike.
//!
//! An entity erased at `t_e` reads as absent at every cut for every version with system time at or below `t_e`,
//! including a descendant's own later versions up to `t_e`; a version written after `t_e` is new data.

use std::{collections::{BTreeMap, BTreeSet}, sync::Arc};

use rtdb_types::{Iid, TableRef, Timestamp};

use crate::footprint::ErasedSubjects;

/// Every erased `(table, iid)` of a lineage chain, with the latest admission time of an erase that named it.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LineageErasures {
    tables: BTreeMap<TableRef, ErasedIids>,
    /// The tables an erase issued by another database of the chain names, each with the latest such erase's `t_e`: no
    /// `Erase` of this database's own log drops their column sketches, which may hold its subjects' values.
    inherited: BTreeMap<TableRef, Timestamp>,
}

/// One table's erased iids, each with the latest `t_e` at or below which its versions read as absent.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ErasedIids(BTreeMap<Iid, Timestamp>);

impl ErasedIids {
    /// Whether a non-erase version of `iid` with system time `system_from` is erased.
    pub fn hides(&self, iid: Iid, system_from: Timestamp) -> bool {
        self.0.get(&iid).is_some_and(|t_e| system_from <= *t_e)
    }

    pub fn t_e(&self, iid: Iid) -> Option<Timestamp> { self.0.get(&iid).copied() }

    pub fn iter(&self) -> impl Iterator<Item = (Iid, Timestamp)> + '_ { self.0.iter().map(|(iid, t_e)| (*iid, *t_e)) }

    pub fn is_empty(&self) -> bool { self.0.is_empty() }
}

impl LineageErasures {
    /// The erasures of a chain with no erase, shared so that a snapshot carries them for nothing.
    pub fn none() -> Arc<Self> {
        static NONE: std::sync::OnceLock<Arc<LineageErasures>> = std::sync::OnceLock::new();
        Arc::clone(NONE.get_or_init(|| Arc::new(Self::default())))
    }

    /// Adds one erase's subjects.
    pub fn add(&mut self, subjects: &ErasedSubjects) {
        for (table, iids) in &subjects.tables {
            let erased = self.tables.entry(table.clone()).or_default();
            for iid in iids {
                let t_e = erased.0.entry(*iid).or_insert(subjects.t_e);
                *t_e = (*t_e).max(subjects.t_e);
            }
        }
    }

    /// Adds every erase `other` holds.
    pub fn extend(&mut self, other: &Self) {
        for (table, iids) in &other.tables {
            let erased = self.tables.entry(table.clone()).or_default();
            for (iid, t_e) in &iids.0 {
                let latest = erased.0.entry(*iid).or_insert(*t_e);
                *latest = (*latest).max(*t_e);
            }
        }
    }

    /// Adds every erase `other`, another database's ledger, holds, as erases this database's own log never folds.
    pub fn extend_inherited(&mut self, other: &Self) {
        self.extend(other);
        for (table, iids) in &other.tables {
            let Some(latest) = iids.0.values().max().copied() else { continue };
            let t_e = self.inherited.entry(table.clone()).or_insert(latest);
            *t_e = (*t_e).max(latest);
        }
    }

    /// Whether an erase another database issued names `table`, so that its column sketches may hold an erased value.
    pub fn inherits_erase_of(&self, table: &TableRef) -> bool { self.inherited.contains_key(table) }

    /// The latest admission time of an erase another database issued that names `table`.
    pub fn inherited_t_e(&self, table: &TableRef) -> Option<Timestamp> { self.inherited.get(table).copied() }

    /// `table`'s erased iids; `None` while no erase of the chain named the table.
    pub fn table(&self, table: &TableRef) -> Option<&ErasedIids> {
        self.tables.get(table).filter(|iids| !iids.is_empty())
    }

    /// Whether a non-erase version of `iid` in `table` with system time `system_from` is erased.
    pub fn hides(&self, table: &TableRef, iid: Iid, system_from: Timestamp) -> bool {
        self.table(table).is_some_and(|iids| iids.hides(iid, system_from))
    }

    /// Masks every version of `iid` in `table`, a row a revoked custody group placed, which reads as absent at every
    /// cut.
    pub fn mask_revoked(&mut self, table: &TableRef, iid: Iid) {
        self.tables.entry(table.clone()).or_default().0.insert(iid, Timestamp::MAX);
    }

    /// Whether a mask explains a lost key of a page of `table` holding iids `lower..=upper`, the oldest written at
    /// `oldest`: one of its iids is masked at or after that time.
    pub fn explains(&self, table: &TableRef, lower: Iid, upper: Iid, oldest: Timestamp) -> bool {
        self.table(table).is_some_and(|iids| iids.0.range(lower..=upper).any(|(_, t_e)| oldest <= *t_e))
    }

    pub fn is_empty(&self) -> bool { self.tables.values().all(ErasedIids::is_empty) }

    /// How many `(table, iid)` subjects it holds.
    pub fn subjects(&self) -> usize { self.tables.values().map(|iids| iids.0.len()).sum() }

    /// One table's erases grouped by admission time, each the set of iids whose latest erase it is.
    pub fn by_t_e(&self, table: &TableRef) -> BTreeMap<Timestamp, BTreeSet<Iid>> {
        let mut grouped: BTreeMap<Timestamp, BTreeSet<Iid>> = BTreeMap::new();
        for (iid, t_e) in self.table(table).into_iter().flat_map(ErasedIids::iter) {
            grouped.entry(t_e).or_default().insert(iid);
        }
        grouped
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    fn erase(t_e: i64, table: &TableRef, iids: &[u8]) -> ErasedSubjects {
        ErasedSubjects { t_e: Timestamp(t_e), tables: BTreeMap::from([(table.clone(), iids.iter().map(|byte| Iid([*byte; 16])).collect::<BTreeSet<_>>())]) }
    }

    #[test]
    fn an_iid_reads_absent_through_its_latest_erase_and_present_after_it() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let mut erased = LineageErasures::default();
        erased.add(&erase(10, &docs, &[1, 2]));
        erased.add(&erase(30, &docs, &[2]));
        let mut ancestor = LineageErasures::default();
        ancestor.add(&erase(20, &docs, &[1]));
        erased.extend(&ancestor);
        assert!(!erased.inherits_erase_of(&docs), "a ledger merged as the database's own is not inherited");
        let mut descendant = LineageErasures::default();
        descendant.extend_inherited(&ancestor);
        assert!(descendant.inherits_erase_of(&docs));
        assert!(!descendant.inherits_erase_of(&notes));
        assert_eq!(descendant.inherited_t_e(&docs), Some(Timestamp(20)));
        assert_eq!(erased.inherited_t_e(&docs), None, "a database's own erases are folded from its log");

        assert!(erased.hides(&docs, Iid([1; 16]), Timestamp(20)));
        assert!(!erased.hides(&docs, Iid([1; 16]), Timestamp(21)), "a version after the latest erase is new data");
        assert!(erased.hides(&docs, Iid([2; 16]), Timestamp(30)));
        assert!(!erased.hides(&docs, Iid([3; 16]), Timestamp(0)));
        assert!(!erased.hides(&notes, Iid([1; 16]), Timestamp(0)), "an erase names its table");
        assert_eq!(erased.by_t_e(&docs), BTreeMap::from([
            (Timestamp(20), BTreeSet::from([Iid([1; 16])])), (Timestamp(30), BTreeSet::from([Iid([2; 16])])),
        ]));
        assert!(LineageErasures::none().is_empty());
    }
}
