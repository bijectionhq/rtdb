//! Ownership coordinates exchanged across the head decision and erasure ports.

use rtdb_format::log_record::scope::{PlaceRange};
use rtdb_domain::cell::{CellRange};

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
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

    /// Whether some cell lies in both `left` and `right`.
    pub fn overlaps(&self, other: &Self) -> bool {
        matches!((self.cells(), other.cells()), (Some(left), Some(right)) if left.overlaps(&right))
    }
}

