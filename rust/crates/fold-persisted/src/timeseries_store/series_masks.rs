//! The retractions of one series block, as the store holds them.
//!
//! The masks are private here. What is hidden at a cut is asked through [`SeriesMasks::at`], which takes an [`AdmittedCut`], so
//! no read of a series can pass over the retained floor.

use super::admitted_cut::AdmittedCut;
use rtdb_format::timeseries::{RoaringBitmap, VersionedRetractions};
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod masks_step;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SeriesMasks(VersionedRetractions);

impl From<VersionedRetractions> for SeriesMasks {
    fn from(masks: VersionedRetractions) -> Self { Self(masks) }
}

/// The masks of one block as a read at an admitted cut sees them.
#[derive(Clone, Copy)]
pub struct MasksAt<'a> {
    masks: &'a VersionedRetractions,
    cut: Version,
}

impl SeriesMasks {
    pub fn at(&self, cut: AdmittedCut) -> MasksAt<'_> { MasksAt { masks: &self.0, cut: cut.version() } }

    /// The stored base mask. It says nothing of when a row was retracted.
    pub fn base(&self) -> &RoaringBitmap { self.0.base() }

    /// The stored masks above the floor, each with the version that retracted its rows.
    pub fn deltas(&self) -> &[(Version, RoaringBitmap)] { self.0.deltas() }

    /// Whether any stored mask names the row, whatever its version.
    pub(super) fn ever_hides(&self, slot: u32) -> bool { self.0.is_retracted_at(slot, Version(masks_step::last_cut())) }

    /// Whether the row was gone once the block made at `created` stood, for the admission of that block. No read is answered
    /// from it. A block of a settled history is made at or below the floor, and there the base mask answers.
    pub(super) fn hid_for_successor(&self, slot: u32, created: Version) -> bool { self.0.is_retracted_at(slot, created) }

    pub(super) fn record_delta(&mut self, committed_at: Version, retracted: RoaringBitmap) -> usize {
        self.0.record_delta(committed_at, retracted)
    }

    pub(super) fn compact_through(&mut self, floor: Version) { self.0.compact_through(floor); }

    pub(super) fn rewind(&mut self, cut: Version) { self.0.rewind(cut); }

    pub(super) fn validate_row_count(&self, row_count: usize) -> Result<()> { self.0.validate_row_count(row_count) }

    pub(super) fn encode(&self) -> Result<Vec<u8>> { self.0.encode() }
}

impl<'a> MasksAt<'a> {
    pub fn hides(self, slot: u32) -> bool { self.masks.is_retracted_at(slot, self.cut) }

    /// Every hidden row.
    pub(super) fn all(self) -> RoaringBitmap { self.masks.effective_at(self.cut) }
}
