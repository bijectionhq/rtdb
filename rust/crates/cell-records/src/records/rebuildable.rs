//! Whether a database's state may be created again from an earlier cut.
//!
//! An immutable lineage is never forked, restored, rewound or succeeded. The policy is in the birth record, so a database
//! without one may be immutable. The Verus area `rebuildable` proves the rule.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::{Db, LineagePolicy};

/// A database whose birth record says its lineage is mutable. Only [`super::ControlRecords::require_rebuildable`] gives
/// one out. A fork, a restore and a declared loss need it for their first effect. A database keeps its lineage policy for life.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Rebuildable {
    db: Db,
}

pub(super) enum Refusal {
    Immutable,
    Unrecorded,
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

/// `lineage_policy` is the one in `db`'s birth record, `None` where `db` has no such record.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Ok <==> lineage_policy == Some(LineagePolicy::Mutable),
        out matches Ok(source) ==> source.database() == db,
        out matches Err(Refusal::Unrecorded) ==> lineage_policy is None,
        out matches Err(Refusal::Immutable) ==> lineage_policy == Some(LineagePolicy::Immutable),
))]
pub(super) fn rebuildable(db: Db, lineage_policy: Option<LineagePolicy>) -> Result<Rebuildable, Refusal> {
    match lineage_policy {
        Some(LineagePolicy::Mutable) => Ok(Rebuildable { db }),
        Some(LineagePolicy::Immutable) => Err(Refusal::Immutable),
        None => Err(Refusal::Unrecorded),
    }
}
