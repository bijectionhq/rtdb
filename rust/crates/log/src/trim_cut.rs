//! The cut that a database's log records may go through. Every call of this
//! crate that destroys one takes a value resting on it, and checks its own
//! position, segment end or page against it.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{Checkpoint, DbRef, Lsn};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A checkpoint that the root register selects and whose stored object holds exactly its cut.
///
/// This crate cannot see the register, so [`Self::held`] takes that half on trust. Only the ledger's
/// `collection::basis::Selected` calls it, and a source rule refuses any other caller.
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug))]
pub struct TrimCut { checkpoint: Checkpoint }

/// The permission to destroy the key of the one record at a position that a [`TrimCut`] covers.
///
/// Only [`TrimCut::release`] makes one, and only this crate can call it, so no other crate can state a position to
/// [`crate::segment_log::commitment::RecordProtection::puncture`]. That call takes it by value, and it is neither `Clone`
/// nor `Copy`, so one decision destroys one record.
///
/// ```compile_fail,E0451
/// let released = rtdb_log::ReleasedRecord { at: logkeeper_contract::Lsn(1) };
/// ```
///
/// ```compile_fail,E0624
/// fn released(cut: &rtdb_log::TrimCut, db: &logkeeper_contract::DbRef) -> Option<rtdb_log::ReleasedRecord> {
///     cut.release(db, logkeeper_contract::Lsn(1))
/// }
/// ```
///
/// ```compile_fail,E0382
/// fn twice(released: rtdb_log::ReleasedRecord) -> (rtdb_log::ReleasedRecord, rtdb_log::ReleasedRecord) {
///     (released, released)
/// }
/// ```
#[must_use]
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub struct ReleasedRecord { at: Lsn }

#[cfg(verus_keep_ghost)]
verus! {
/// The last position at or below `asked` that a checkpoint ending at `held` lets go.
pub open spec fn trim_limit(asked: nat, held: nat) -> nat {
    if asked < held { asked } else { held }
}

impl TrimCut {
    pub closed spec fn named(self) -> Checkpoint { self.checkpoint }
    pub open spec fn end(self) -> u64 { self.named().through.0 }
}

impl ReleasedRecord {
    pub closed spec fn position(self) -> Lsn { self.at }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl TrimCut {
    /// `opened` is the cut that the checkpoint's stored object holds. Nothing past it can be recovered from there, so an
    /// object that holds another cut lets nothing go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (opened.0 == checkpoint.through.0),
        out matches Some(cut) ==> cut.named() == checkpoint,
    ))]
    pub fn held(checkpoint: Checkpoint, opened: Lsn) -> Option<Self> {
        if opened.0 != checkpoint.through.0 { return None; }
        Some(Self { checkpoint })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.named()))]
    pub fn checkpoint(&self) -> &Checkpoint { &self.checkpoint }

    /// Whether `db`'s records through `through` may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.named().db.database() == db.database() && through.0 <= self.end()),
    ))]
    pub fn covers(&self, db: &DbRef, through: Lsn) -> bool {
        self.checkpoint.db.same_database(db) && through.0 <= self.checkpoint.through.0
    }

    /// Lets the record of `db` at `at` go, if this cut covers it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == (self.named().db.database() == db.database() && at.0 <= self.end()),
        out matches Some(released) ==> released.position() == at,
    ))]
    pub(crate) fn release(&self, db: &DbRef, at: Lsn) -> Option<ReleasedRecord> {
        if self.covers(db, at) { Some(ReleasedRecord { at }) } else { None }
    }

    /// The last position at or below `most` whose record may go.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.0 as nat == trim_limit(most.0 as nat, self.end() as nat),
    ))]
    pub fn limit(&self, most: Lsn) -> Lsn {
        if most.0 < self.checkpoint.through.0 { most } else { self.checkpoint.through }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReleasedRecord {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position()))]
    pub fn at(&self) -> Lsn { self.at }

    /// A release with no cut, for tests of the record itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(at: Lsn) -> Self { Self { at } }
}
