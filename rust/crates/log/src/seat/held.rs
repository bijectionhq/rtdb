#![allow(unexpected_cfgs)]

//! What a seat lends as evidence that it is current and still holds the packets of one append settled.

use logkeeper_contract::Lsn;
use rtdb_storage_encoding::coord::{DatabaseId, WriterEpoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The seat that writes `database` at `epoch` sent the packets that end at `end`, each was acknowledged, and nothing had
/// ended the seat's authority over them. Only [`crate::segment_log::SeatedLog::require_settlement`] forms it, from its own
/// database and epoch and from the last packet's own end.
///
/// It is perishable: a fence, a withdrawal or an append of unknown outcome ends it. The step it permits consumes it.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct PacketsHeldNow {
    database: DatabaseId,
    epoch: WriterEpoch,
    end: Lsn,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl PacketsHeldNow {
        pub closed spec fn owner(self) -> DatabaseId { self.database }
        pub closed spec fn tenure(self) -> WriterEpoch { self.epoch }
        pub closed spec fn at(self) -> Lsn { self.end }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl PacketsHeldNow {
    /// The seat of `database` at `epoch` checked its packets through `end`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.owner() == database, out.tenure() == epoch, out.at() == end,
    ))]
    pub(crate) fn checked(database: DatabaseId, epoch: WriterEpoch, end: Lsn) -> Self { Self { database, epoch, end } }

    /// Whether these are the packets of the group of `database` that ends at `through`, written at `epoch`.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == (self.owner() == database && self.tenure() == epoch && self.at() == through),
    ))]
    pub fn holds(&self, database: DatabaseId, epoch: WriterEpoch, through: Lsn) -> bool {
        self.database.same(database) && self.epoch.0 == epoch.0 && self.end.0 == through.0
    }

    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(database: DatabaseId, epoch: WriterEpoch, end: Lsn) -> Self { Self::checked(database, epoch, end) }
}

#[test]
fn held_packets_are_those_of_one_group_only() {
    let (own, other) = (DatabaseId([1; 16]), DatabaseId([2; 16]));
    let held = PacketsHeldNow::checked(own, WriterEpoch(5), Lsn(11));
    assert!(held.holds(own, WriterEpoch(5), Lsn(11)));
    assert!(!held.holds(other, WriterEpoch(5), Lsn(11)), "another database at the same position and epoch");
    assert!(!held.holds(own, WriterEpoch(6), Lsn(11)));
    assert!(!held.holds(own, WriterEpoch(5), Lsn(12)));
}
