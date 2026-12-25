//! Rows seen through windows: a page may stand on a part of the rows of another one, and that on a part of a third.
//!
//! A row of a window is the row of what lies below it, as many places behind the window's start. Rows that are one slice of
//! the window are therefore one slice below it. `verification/verus/row_window` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

#[cfg(verus_keep_ghost)]
use vstd::{arithmetic::div_mod::{lemma_fundamental_div_mod, lemma_fundamental_div_mod_converse}, prelude::*};

/// The row below that `row` of the window `span` is. `None` past the last row.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (span.start + row < span.end),
        out matches Some(below) ==> below == span.start + row,
))]
pub fn row_below(span: &Range<usize>, row: usize) -> Option<usize> {
    if span.start >= span.end || row >= span.end - span.start { return None; }
    Some(span.start + row)
}

/// The rows below that `rows` of the window `span` are. `None` where they are not all in the window.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (rows.start <= rows.end && span.start + rows.end <= span.end),
        out matches Some(below) ==> below.start == span.start + rows.start && below.end == span.start + rows.end,
))]
pub fn rows_below(span: &Range<usize>, rows: &Range<usize>) -> Option<Range<usize>> {
    if rows.start > rows.end || span.start > span.end || rows.end > span.end - span.start { return None; }
    Some(span.start + rows.start..span.start + rows.end)
}

/// The rows of a page of `width` rows that `rows` are where the page is repeated without end. `None` where they are not one
/// slice of the page.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        (out is Some) == (0 < width && rows.start < rows.end && rows.start as int % width as int + (rows.end - rows.start) <= width),
        out matches Some(page) ==> {
            &&& page.end - page.start == rows.end - rows.start
            &&& page.end <= width
            &&& forall|row: int| rows.start <= row < rows.end ==> #[trigger] (row % width as int) == page.start + (row - rows.start)
        },
))]
pub fn repeated_rows(width: usize, rows: &Range<usize>) -> Option<Range<usize>> {
    if width == 0 || rows.start >= rows.end { return None; }
    let start = rows.start % width;
    let count = rows.end - rows.start;
    if count > width - start { return None; }
    #[cfg(verus_keep_ghost)]
    proof! {
        let (w, first) = (width as int, rows.start as int);
        assert forall|row: int| first <= row < rows.end implies #[trigger] (row % w) == start + (row - first) by {
            lemma_fundamental_div_mod(first, w);
            assert(first == (first / w) * w + start) by (nonlinear_arith)
                requires first == w * (first / w) + first % w, start == first % w;
            lemma_fundamental_div_mod_converse(row, w, first / w, start + (row - first));
        }
    }
    Some(start..start + count)
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn windows_stay_inside_what_they_stand_on() {
        assert_eq!([row_below(&(3..5), 0), row_below(&(3..5), 1), row_below(&(3..5), 2)], [Some(3), Some(4), None]);
        assert_eq!([rows_below(&(3..9), &(1..4)), rows_below(&(3..9), &(6..6))], [Some(4..7), Some(9..9)]);
        assert_eq!([rows_below(&(3..9), &(1..7)), rows_below(&(3..9), &Range { start: 4, end: 1 })], [None, None]);
    }

    #[test]
    fn a_repeated_page_is_lent_inside_one_repetition() {
        assert_eq!([repeated_rows(4, &(9..11)), repeated_rows(4, &(8..12))], [Some(1..3), Some(0..4)]);
        assert_eq!([repeated_rows(4, &(10..13)), repeated_rows(4, &(0..5)), repeated_rows(0, &(0..1))], [None, None, None]);
    }
}
