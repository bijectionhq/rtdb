//! The only ways to taint files for a rewrite: an erase steps a table's `last_erase`, which taints the files admitted
//! before it, and a custody revocation taints only the files admitted before it whose custody index may hold its group.
//! An erase's taints come with the erase ledger entry they owe; a revocation needs none, because its rewrite masks no
//! subject, and is built only where the fold records it.

use std::collections::BTreeSet;

use rtdb_value::{error::{Anomaly, Result}, id::{Iid, TableRef}, timestamp::Timestamp, coord::Version};

use super::CatalogEvent;
use crate::root_metadata::CustodyRevocations;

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
    /// The tables an erase by predicate names that it removed no row of here, which the entry names all the same, so
    /// that the databases forked from this one resolve the predicate against their own rows.
    scoped: Vec<TableRef>,
}

impl OwedNotice {
    pub fn at(&self) -> Version { self.at }
    pub fn t_e(&self) -> Timestamp { self.t_e }
    pub fn erased(&self) -> &[(TableRef, Iid, u64)] { &self.erased }
    pub fn scoped(&self) -> &[TableRef] { &self.scoped }

    /// `owed`, the notice of an erase at `at` admitted at `t_e`, owing an entry for `scoped` too: an erase of no row
    /// here owes one naming only them.
    pub fn with_scoped(owed: Option<Self>, at: Version, t_e: Timestamp, scoped: Vec<TableRef>) -> Option<Self> {
        if scoped.is_empty() { return owed; }
        let mut owed = owed.unwrap_or(Self { at, t_e, erased: Vec::new(), scoped: Vec::new() });
        owed.scoped = scoped;
        Some(owed)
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
        (taints, Some(OwedNotice { at, t_e, erased, scoped: Vec::new() }))
    }

}

/// A custody revocation at `at` of `group`, which taints each file admitted before it whose custody index may hold the
/// group: its protected versions' clear columns stay readable there until a rewrite writes them as deletes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Revocation {
    at: Version,
    group: [u8; 16],
}

impl Revocation {
    pub fn at(&self) -> Version { self.at }
    pub fn group(&self) -> &[u8; 16] { &self.group }

    /// The revocation of `group` at `at`, where `meta` records it there; none where it records an earlier one, which
    /// tainted the files then.
    pub fn of(meta: &impl CustodyRevocations, group: [u8; 16], at: Version) -> Result<Option<CatalogEvent>> {
        match meta.revoked_at(group) {
            Some(revoked) if revoked == at => Ok(Some(CatalogEvent::Revoke(Revocation { at, group }))),
            Some(revoked) if revoked < at => Ok(None),
            _ => Err(Anomaly::fault("rtdb.index/revocation-taint", "The fold records no revocation of the custody group here")),
        }
    }

    /// Whether this revocation taints a file admitted at `admitted` whose descriptor is `file`.
    pub fn taints(&self, admitted: Version, file: &rtdb_format::log::proto::publication::File) -> bool {
        rtdb_fold_core::publish_step::revocation_taints_input(admitted.0, self.at.0,
            rtdb_format::CustodyIndex::of_file(file).may_hold(&self.group))
    }

    /// Restores a revocation a catalog page recorded.
    pub(super) fn recorded(at: Version, group: [u8; 16]) -> Self { Self { at, group } }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meta::FoldMeta;

    #[test]
    fn an_erase_taints_each_table_it_erased_from_once_and_owes_the_notice_naming_its_rows() {
        let (docs, notes) = (TableRef::new("public", "docs"), TableRef::new("public", "notes"));
        let erased = vec![(docs.clone(), Iid([1; 16]), 0), (notes.clone(), Iid([2; 16]), 1), (docs.clone(), Iid([3; 16]), 2)];
        let (taints, owed) = Taint::erased(Version(7), Timestamp(70), erased.clone());
        assert_eq!(taints, [docs, notes].map(|table| CatalogEvent::Erase(Taint { table, at: Version(7) })));
        assert_eq!(owed, Some(OwedNotice { at: Version(7), t_e: Timestamp(70), erased, scoped: Vec::new() }));
        assert_eq!(Taint::erased(Version(7), Timestamp(70), Vec::new()), (Vec::new(), None));
        let table = TableRef::new("public", "docs");
        let scoped = OwedNotice::with_scoped(None, Version(8), Timestamp(80), vec![table.clone()]).unwrap();
        assert_eq!((scoped.erased(), scoped.scoped()), (&[][..], &[table][..]), "an erase of no row here owes an entry naming its table");
        assert_eq!(OwedNotice::with_scoped(None, Version(8), Timestamp(80), Vec::new()), None);
    }

    #[test]
    fn a_revocation_taints_only_where_the_fold_records_the_group_revoked() {
        let meta = FoldMeta::new([1; 16]);
        assert!(Revocation::of(&meta, [5; 16], Version(3)).is_err());
    }
}
