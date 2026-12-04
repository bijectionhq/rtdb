//! The only ways to step a table's `last_erase`, which taints the files admitted before it for the erasure rewrite.
//! An erase's taints come with the erase ledger entry they owe; a custody revocation's need none, because its rewrite
//! masks no subject, and are built only where the fold records that revocation.

use std::collections::BTreeSet;

use rtdb_types::{Anomaly, Iid, Result, TableRef, Timestamp, kernel::Pos};

use super::CatalogEvent;
use crate::fold_meta::{CustodyGroupId, FoldMeta};

/// One table's step of `last_erase` to `at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Taint {
    table: TableRef,
    at: Pos,
}

/// The erase ledger entry an erase at `at` owes: its admission time and the subjects it removed from each table, which
/// its writer writes before the erase is acknowledged, so that a rewrite witnessing the erase can mask it and the erase
/// job can find what it reached in every descendant.
#[must_use = "a table tainted by an erase can only be rewritten once its ledger entry is written"]
#[derive(Clone, Debug, PartialEq)]
pub struct OwedNotice {
    at: Pos,
    /// The erase's admission time: every version of its subjects at or below it is erased.
    t_e: Timestamp,
    erased: Vec<(TableRef, Iid)>,
}

impl OwedNotice {
    pub fn at(&self) -> Pos { self.at }
    pub fn t_e(&self) -> Timestamp { self.t_e }
    pub fn erased(&self) -> &[(TableRef, Iid)] { &self.erased }
}

impl Taint {
    pub fn table(&self) -> &TableRef { &self.table }
    pub fn at(&self) -> Pos { self.at }

    /// The taints of an erase at `at` of `erased`, one per table it removed a subject from, with the notice naming them.
    pub fn erased(at: Pos, t_e: Timestamp, erased: Vec<(TableRef, Iid)>) -> (Vec<CatalogEvent>, Option<OwedNotice>) {
        if erased.is_empty() { return (Vec::new(), None); }
        let tables: BTreeSet<TableRef> = erased.iter().map(|(table, _)| table.clone()).collect();
        let taints = tables.into_iter().map(|table| CatalogEvent::Erase(Taint { table, at })).collect();
        (taints, Some(OwedNotice { at, t_e, erased }))
    }

    /// The taints of `tables` at `at`, where `meta` records `group` revoked; none where it records an earlier revocation,
    /// which tainted them then. `tables` are those whose files' custody indexes may hold the group's protected versions,
    /// whose clear columns stay readable in them; the rewrite takes every file of theirs admitted before the revocation.
    pub fn revoked(meta: &FoldMeta, group: CustodyGroupId, at: Pos, tables: impl IntoIterator<Item = TableRef>) -> Result<Vec<CatalogEvent>> {
        match meta.revoked_custody_positions().find(|(revoked, _)| *revoked == group) {
            Some((_, revoked)) if revoked == at => Ok(tables.into_iter().map(|table| CatalogEvent::Erase(Taint { table, at })).collect()),
            Some((_, revoked)) if revoked < at => Ok(Vec::new()),
            _ => Err(Anomaly::fault("rtdb.index/revocation-taint", "The fold records no revocation of the custody group here")),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_erase_taints_each_table_it_erased_from_once_and_owes_the_notice_naming_its_rows() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let erased = vec![(docs.clone(), Iid([1; 16])), (notes.clone(), Iid([2; 16])), (docs.clone(), Iid([3; 16]))];
        let (taints, owed) = Taint::erased(Pos(7), Timestamp(70), erased.clone());
        assert_eq!(taints, [docs, notes].map(|table| CatalogEvent::Erase(Taint { table, at: Pos(7) })));
        assert_eq!(owed, Some(OwedNotice { at: Pos(7), t_e: Timestamp(70), erased }));
        assert_eq!(Taint::erased(Pos(7), Timestamp(70), Vec::new()), (Vec::new(), None));
    }

    #[test]
    fn a_revocation_taints_only_where_the_fold_records_the_group_revoked() {
        let meta = FoldMeta::new([1; 16]);
        assert!(Taint::revoked(&meta, [5; 16], Pos(3), [TableRef::new("public", "docs")]).is_err());
    }
}
