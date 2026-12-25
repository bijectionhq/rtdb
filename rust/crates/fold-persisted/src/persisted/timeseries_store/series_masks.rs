//! The retractions of one series block, as the store holds them.
//!
//! The masks are private here. What is hidden at a cut is asked through [`SeriesMasks::at`], which takes an [`AdmittedCut`], so
//! no read of a series can pass over the retained floor.

use super::admitted_cut::AdmittedCut;
use arrow_array::RecordBatch;
use rtdb_format::timeseries::{RoaringBitmap, TimeSeriesBlock, TimeSeriesValueRef, VersionedRetractions};
use rtdb_value::{coord::Version, error::Result};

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
    pub(super) fn ever_hides(&self, slot: u32) -> bool { self.0.is_retracted_at(slot, Version(u64::MAX)) }

    /// Whether the row was gone once the block made at `created` stood, for the admission of that block. No read is answered
    /// from it. A block of a settled history is made at or below the floor, and there the base mask answers.
    pub(super) fn hid_for_successor(&self, slot: u32, created: Version) -> bool { self.0.is_retracted_at(slot, created) }

    pub(super) fn record_delta(&mut self, committed_at: Version, retracted: RoaringBitmap) -> usize {
        self.0.record_delta(committed_at, retracted)
    }

    pub(super) fn compact_through(&mut self, floor: Version) { self.0.compact_through(floor); }

    pub(super) fn truncated_at(&self, cut: Version) -> Self { Self(self.0.truncated_at(cut)) }

    pub(super) fn rewind(&mut self, cut: Version) { self.0.rewind(cut); }

    pub(super) fn validate_row_count(&self, row_count: usize) -> Result<()> { self.0.validate_row_count(row_count) }

    pub(super) fn encode(&self) -> Result<Vec<u8>> { self.0.encode() }
}

impl<'a> MasksAt<'a> {
    pub fn hides(self, slot: u32) -> bool { self.masks.is_retracted_at(slot, self.cut) }

    /// Every hidden row.
    pub(super) fn all(self) -> RoaringBitmap { self.masks.effective_at(self.cut) }

    pub(super) fn count(self) -> usize { self.masks.retracted_count_at(self.cut) }

    pub(super) fn point_entry(self, block: &TimeSeriesBlock, t: i64) -> Option<Option<TimeSeriesValueRef<'_>>> {
        block.point_entry_at_cut(t, self.masks, self.cut)
    }

    pub(super) fn range_scan(
        self, block: &'a TimeSeriesBlock, t0: i64, t1: i64,
    ) -> impl Iterator<Item = (i64, Option<TimeSeriesValueRef<'a>>)> + 'a {
        block.range_scan_at(t0, t1, self.masks, self.cut)
    }

    /// The first column under the name `value`.
    pub(super) fn renamed_batch(self, block: &TimeSeriesBlock, t0: i64, t1: i64, value: &str) -> Result<RecordBatch> {
        block.to_record_batch_range_renamed_at(t0, t1, value, self.masks, self.cut)
    }

    /// The named columns, or all of them.
    pub(super) fn batch(self, block: &TimeSeriesBlock, t0: i64, t1: i64, columns: Option<&[&str]>) -> Result<RecordBatch> {
        match columns {
            Some(columns) => block.to_record_batch_projected_range_at(t0, t1, self.masks, self.cut, columns),
            None => block.to_record_batch_range_at(t0, t1, self.masks, self.cut),
        }
    }
}
