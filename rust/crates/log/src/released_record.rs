//! The permission to destroy one log record.

#![allow(unexpected_cfgs)]

use logkeeper_contract::{LogRef, Lsn};
#[cfg(any(not(verus_keep_ghost), feature = "verus"))]
use crate::release_evidence::TrimCut;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use crate::trim_cut::TrimCut;
#[cfg(verus_keep_ghost)]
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
/// fn released(cut: &rtdb_log::TrimCut, log: &logkeeper_contract::LogRef) -> Option<rtdb_log::ReleasedRecord> {
///     rtdb_log::ReleasedRecord::of(cut, true, log, logkeeper_contract::Lsn(1))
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
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct ReleasedRecord { at: Lsn }

#[cfg(verus_keep_ghost)]
verus! {
// lean-link: trim_release = RTDB.System.Compose.TrimRelease.permits
pub open spec fn of_spec(consistent: bool, same: bool, position: u64, held: u64) -> bool {
    consistent && same && position <= held
}

impl ReleasedRecord {
    pub closed spec fn position(self) -> Lsn { self.at }
}
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ReleasedRecord {
    /// Lets the record of `log` at `at` go, if the segment is consistent and `cut` covers it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_some() == of_spec(consistent, cut.named().log_ref.identity() == log.identity(), at.0, cut.end()),
        out.is_some() == (consistent && cut.named().log_ref.identity() == log.identity() && at.0 <= cut.end()),
        out matches Some(released) ==> released.position() == at,
    ))]
    pub(crate) fn of(cut: &TrimCut, consistent: bool, log: &LogRef, at: Lsn) -> Option<Self> {
        if consistent && cut.covers(log, at) { Some(Self { at }) } else { None }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.position()))]
    pub fn at(&self) -> Lsn { self.at }

    /// A release with no cut, for tests of the record itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(at: Lsn) -> Self { Self { at } }
}
