//! An existing database selected as a source of a snapshot.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::Db;

/// A recorded database that can supply a snapshot.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rebuildable {
    db: Db,
}

#[cfg(verus_keep_ghost)]
verus! {

impl Rebuildable {
    pub closed spec fn database(&self) -> Db { self.db }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Rebuildable {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.database()))]
    pub fn db(&self) -> Db { self.db }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> record is Some,
        out matches Some(source) ==> source.database() == db,
))]
pub(super) fn recorded<T>(db: Db, record: Option<T>) -> Option<Rebuildable> {
    match record {
        Some(_) => Some(Rebuildable { db }),
        None => None,
    }
}

#[cfg(test)]
#[test]
fn a_copied_snapshot_source_keeps_the_selected_database() {
    let db = Db(uuid::Uuid::from_u128(42));
    let selected = recorded(db, Some(()));
    let copied = selected.as_ref().copied().unwrap();
    assert_eq!(copied.db(), db);
    assert_eq!(recorded(db, None::<()>), None);
}
