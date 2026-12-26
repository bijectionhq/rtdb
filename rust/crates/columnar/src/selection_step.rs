//! Decisions made from predicate counts and explicit row numbers, before accessing Arrow buffers.
#![allow(unexpected_cfgs)]

use std::ops::Range;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Every index, including repeated indices, must name a row of this batch.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (forall|i: int| 0 <= i < indices@.len() ==> #[trigger] indices@[i] < rows),
))]
pub fn indices_fit(indices: &[u32], rows: usize) -> bool {
    let mut at = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            at <= indices@.len(),
            forall|i: int| 0 <= i < at ==> #[trigger] indices@[i] < rows,
        decreases indices@.len() - at,
    ))]
    while at < indices.len() {
        if indices[at] as usize >= rows { return false; }
        at += 1;
    }
    true
}

/// For a nullable predicate, a set bit behind a null would select an extra row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selected == set_bits)))]
// lean-link: column_cell = RTDB.Read.ValueColumns.sameExtent
pub fn null_slots_clear(selected: usize, set_bits: usize) -> bool {
    set_bits == selected
}

/// A mask must have one bit per input row even if it selects no rows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (bits == rows)))]
// lean-link: column_cell = RTDB.Read.ValueColumns.sameExtent
pub fn mask_fits(bits: usize, rows: usize) -> bool {
    rows == bits
}

/// In a mask with no nulls every true bit represents exactly one selected row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selected == rows)))]
// lean-link: column_cell = RTDB.Read.ValueColumns.sameExtent
pub fn selects_all(selected: usize, rows: usize) -> bool {
    rows == selected
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (selected == 0)))]
// lean-link: column_cell = RTDB.Read.ValueColumns.noSelection
pub fn selects_none(selected: usize) -> bool {
    selected == 0
}

/// A single slice can stand for the predicate only when its first run accounts for every selected row.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> start < end && start + selected == end,
    out matches Some(span) ==> span.start == start && span.end == end,
))]
pub fn single_span(start: usize, end: usize, selected: usize) -> Option<Range<usize>> {
    if start < end && end - start == selected { Some(start..end) } else { None }
}

/// The smallest whole number of bytes that holds the bits, plus the mask overhead.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    256 <= out,
    bits <= 8 * (out - 256) < bits + 8,
))]
pub fn bitmap_bound(bits: usize) -> usize {
    let bytes = bits / 8;
    if bits % 8 == 0 { bytes + 256 } else { bytes + 257 }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn indices_may_repeat_but_the_end_is_exclusive() {
        assert!(indices_fit(&[], 0));
        assert!(indices_fit(&[1, 0, 1], 2));
        assert!(!indices_fit(&[1, 0, 2], 2));
        assert!(!indices_fit(&[u32::MAX], u32::MAX as usize));
    }

    #[test]
    fn an_empty_batch_selects_every_row_and_no_rows() {
        assert!(mask_fits(0, 0) && selects_all(0, 0) && selects_none(0));
        assert!(!selects_none(1));
        assert!(!null_slots_clear(0, 1));
        assert!(null_slots_clear(usize::MAX, usize::MAX));
    }

    #[test]
    fn the_first_run_must_cover_the_whole_selection() {
        assert_eq!(single_span(7, 9, 2), Some(7..9));
        assert_eq!(single_span(7, 9, 3), None);
        assert_eq!(single_span(7, 7, 0), None);
        assert_eq!(single_span(usize::MAX, 0, 1), None);
    }

    #[test]
    fn the_last_partial_byte_is_charged() {
        assert_eq!([0, 1, 8, 9, usize::MAX].map(bitmap_bound), [256, 257, 257, 258, usize::MAX / 8 + 257]);
    }
}
