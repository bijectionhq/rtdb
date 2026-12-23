//! Ownership coordinates exchanged across the head decision and erasure ports.

use rtdb_format::log_record::scope::{PlaceRange};
use rtdb_domain::cell::{CellRange};

mod range;
pub use range::PlacedRange;

impl From<&PlaceRange> for PlacedRange {
    fn from(range: &PlaceRange) -> Self {
        match range {
            PlaceRange::Home => Self::Home,
            PlaceRange::Prefixes { start, end } => Self::Prefixes {
                start: u32::from_be_bytes(*start),
                end: end.map(u32::from_be_bytes),
            },
            PlaceRange::Cells { start, end } => Self::Cells {
                start: u64::from_be_bytes(*start),
                end: end.map(u64::from_be_bytes),
            },
        }
    }
}

impl PlacedRange {
    /// The range of the cells `[start, end)` (`end` up to `2^64`) in its one canonical form: `Prefixes` where both bounds lie
    /// on place boundaries, `Cells` otherwise, so two ranges over the same cells are equal as values.
    pub fn of_cells(start: u64, end: u128) -> Self {
        match PlaceRange::of_cells(start, end) {
            PlaceRange::Prefixes { start, end } => Self::Prefixes { start: u32::from_be_bytes(start), end: end.map(u32::from_be_bytes) },
            PlaceRange::Cells { start, end } => Self::Cells { start: u64::from_be_bytes(start), end: end.map(u64::from_be_bytes) },
            PlaceRange::Home => Self::Home,
        }
    }

    /// The cells of this range as a [`CellRange`], `None` for `Home` and for an empty range.
    pub fn cells(&self) -> Option<CellRange> { self.bounds().and_then(|(start, end)| CellRange::wide(u128::from(start), end)) }

    /// The ranges `ranges` hold, coalesced into maximal runs in cell order, each in its canonical form: what two sets of
    /// ranges are compared by (SHARD-v2 R57 §2), so a range written as `Prefixes` and the same cells written as `Cells`, or two
    /// adjacent ranges and the one they make, are equal. `Home` holds no cell and is dropped.
    pub fn coalesced(ranges: &[Self]) -> Vec<Self> {
        let cells = ranges.iter().filter_map(Self::cells).collect::<Vec<_>>();
        CellRange::coalesce(cells).into_iter().map(|run| Self::of_cells(run.start, run.end_wide())).collect()
    }

    /// Whether some cell lies in both `left` and `right`.
    pub fn overlaps(&self, other: &Self) -> bool {
        matches!((self.cells(), other.cells()), (Some(left), Some(right)) if left.overlaps(&right))
    }
}

