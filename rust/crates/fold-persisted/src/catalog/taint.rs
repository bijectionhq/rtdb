//! The one way to taint files for a rewrite: an erase steps a table's `last_erase`, which taints the files admitted
//! before it. Its taints come with the erase ledger entry they owe.

use std::collections::BTreeSet;

use rtdb_fold_core::erasure::EraseMark;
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
    /// The tables an erase by predicate names that it removed no row of here, which the entry names all the same, so
    /// that the databases forked from this one resolve the predicate against their own rows.
    scoped: Vec<TableRef>,
}

impl OwedNotice {
    pub fn at(&self) -> Version { self.at }
    pub fn t_e(&self) -> Timestamp { self.t_e }
    pub fn erased(&self) -> &[(TableRef, Iid, u64)] { &self.erased }
    pub fn versions(&self) -> &[(TableRef, Iid, EraseMark)] { &self.versions }
    pub fn scoped(&self) -> &[TableRef] { &self.scoped }

    /// `owed`, the notice of an erase at `at` admitted at `t_e`, owing an entry for `scoped` too: an erase of no row
    /// here owes one naming only them.
    pub fn with_scoped(owed: Option<Self>, at: Version, t_e: Timestamp, scoped: Vec<TableRef>) -> Option<Self> {
        if scoped.is_empty() { return owed; }
        let mut owed = owed.unwrap_or(Self { at, t_e, erased: Vec::new(), versions: Vec::new(), scoped: Vec::new() });
        owed.scoped = scoped;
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
        let mut owed = owed.unwrap_or(Self { at, t_e, erased: Vec::new(), versions: Vec::new(), scoped: Vec::new() });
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
        (taints, Some(OwedNotice { at, t_e, erased, versions: Vec::new(), scoped: Vec::new() }))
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
        assert_eq!(owed, Some(OwedNotice { at: Version(7), t_e: Timestamp(70), erased: erased.clone(), versions: Vec::new(), scoped: Vec::new() }));
        let version = EraseMark { time: Timestamp(40), ordinal: 2 };
        let (more, exact) = OwedNotice::with_versions(owed, Version(7), Timestamp(70), vec![(TableRef::new("public", "docs"), Iid([4; 16]), version), (TableRef::new("public", "tags"), Iid([5; 16]), version)]);
        assert_eq!(more, [CatalogEvent::Erase(Taint { table: TableRef::new("public", "tags"), at: Version(7) })], "a table the erase tainted already is not tainted twice");
        assert_eq!(exact.unwrap().versions().len(), 2);
        assert_eq!(Taint::erased(Version(7), Timestamp(70), Vec::new()), (Vec::new(), None));
        let table = TableRef::new("public", "docs");
        let scoped = OwedNotice::with_scoped(None, Version(8), Timestamp(80), vec![table.clone()]).unwrap();
        assert_eq!((scoped.erased(), scoped.scoped()), (&[][..], &[table][..]), "an erase of no row here owes an entry naming its table");
        assert_eq!(OwedNotice::with_scoped(None, Version(8), Timestamp(80), Vec::new()), None);
    }
}
