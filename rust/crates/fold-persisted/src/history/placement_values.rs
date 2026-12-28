//! Ownership coordinates exchanged across the head decision and erasure ports.

use rtdb_format_keys::log_record::scope::PlaceRange;

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod intervals;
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
        Self::from(&PlaceRange::of_cells(start, end))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_last_place_reaches_the_last_cell_but_not_its_neighbors() {
        let top = 1u128 << 64;
        let boundary = u64::from(u32::MAX) << 32;
        let last = PlacedRange::of_cells(boundary, top);
        assert_eq!(last, PlacedRange::Prefixes { start: u32::MAX, end: None });
        assert_eq!(last.cells().unwrap().end_wide(), top);
        let tail = PlacedRange::of_cells(u64::MAX, top);
        assert_eq!(tail, PlacedRange::Cells { start: u64::MAX, end: None });
        assert!(last.overlaps(&tail));
        assert!(tail.overlaps(&last));
        for disjoint in [
            PlacedRange::Home,
            PlacedRange::of_cells(0, u128::from(boundary)),
            PlacedRange::of_cells(boundary, u128::from(boundary)),
            PlacedRange::of_cells(u64::MAX, 1),
        ] {
            assert!(!last.overlaps(&disjoint));
            assert!(!disjoint.overlaps(&last));
        }
    }
}

