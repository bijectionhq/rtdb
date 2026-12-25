//! The permission to destroy one log record.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{DbRef, Lsn};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use rtdb_log_release::TrimCut;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::trim_cut::TrimCut;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

/// The permission to destroy the key of the one record at a position that a [`TrimCut`] covers.
///
/// Only [`Self::of`] makes one, and only this crate can call it, so no other crate can state a position to
/// [`crate::segment_log::commitment::RecordProtection::puncture`]. That call takes it by value, and it is neither `Clone`
/// nor `Copy`, so one decision destroys one record.
///
/// ```compile_fail,E0451
/// let released = rtdb_log::ReleasedRecord { at: logkeeper_contract::Lsn(1) };
/// ```
///
/// ```compile_fail,E0624
/// fn released(cut: &rtdb_log::TrimCut, db: &logkeeper_contract::DbRef) -> Option<rtdb_log::ReleasedRecord> {
///     rtdb_log::ReleasedRecord::of(cut, db, logkeeper_contract::Lsn(1))
/// }
/// ```
///
/// ```compile_fail,E0382
/// fn twice(released: rtdb_log::ReleasedRecord) -> (rtdb_log::ReleasedRecord, rtdb_log::ReleasedRecord) {
///     (released, released)
/// }
/// ```
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
pub struct ReleasedRecord { at: Lsn }

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
impl ReleasedRecord {
    pub closed spec fn position(self) -> Lsn { self.at }
}
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ReleasedRecord {
    /// Lets the record of `db` at `at` go, if `cut` covers it.
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures
        out.is_some() == (cut.named().db.database() == db.database() && at.0 <= cut.end()),
        out matches Some(released) ==> released.position() == at,
    ))]
    pub(crate) fn of(cut: &TrimCut, db: &DbRef, at: Lsn) -> Option<Self> {
        if cut.covers(db, at) { Some(Self { at }) } else { None }
    }

    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out => ensures out == self.position()))]
    pub fn at(&self) -> Lsn { self.at }

    /// A release with no cut, for tests of the record itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(at: Lsn) -> Self { Self { at } }
}
