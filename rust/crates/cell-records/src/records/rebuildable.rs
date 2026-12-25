//! Whether a database's state may be created again from an earlier cut.
//!
//! A ledger database is never forked, restored, rewound or succeeded. Its class is in its birth record, so a database
//! without one may be a ledger. The Verus area `rebuildable` proves the rule.

#![allow(unexpected_cfgs)]

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

use super::{DatabaseClass, Db};

/// A database whose birth record says it is a data database. Only [`super::ControlRecords::require_rebuildable`] gives
/// one out. A fork, a restore and a declared loss need it for their first effect. A database keeps its class for life.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub struct Rebuildable {
    db: Db,
}

pub(super) enum Refusal {
    Ledger,
    Unrecorded,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {

impl Rebuildable {
    pub closed spec fn database(&self) -> Db { self.db }
}

} // verus!

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Rebuildable {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.database()))]
    pub fn db(&self) -> Db { self.db }
}

/// `class` is the class in `db`'s birth record, `None` where `db` has no such record.
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
    ensures
        out is Ok <==> class == Some(DatabaseClass::Data),
        out matches Ok(source) ==> source.database() == db,
        out matches Err(Refusal::Unrecorded) ==> class is None,
        out matches Err(Refusal::Ledger) ==> class == Some(DatabaseClass::Ledger),
))]
pub(super) fn rebuildable(db: Db, class: Option<DatabaseClass>) -> Result<Rebuildable, Refusal> {
    match class {
        Some(DatabaseClass::Data) => Ok(Rebuildable { db }),
        Some(DatabaseClass::Ledger) => Err(Refusal::Ledger),
        None => Err(Refusal::Unrecorded),
    }
}
