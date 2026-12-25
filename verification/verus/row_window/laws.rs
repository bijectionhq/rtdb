// What a page over a part of another page relies on.

use crate::row_window::{repeated_rows, row_below, rows_below};
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// ROW-WINDOW-1. A window on a window reads the row that the outer one reads there, and no row outside of it.
fn a_window_on_a_window_reads_its_rows(span: &Range<usize>, rows: &Range<usize>, row: usize) -> (out: Option<usize>)
    requires row < usize::MAX,
    ensures out matches Some(below) ==> below == span.start + rows.start + row && rows.start + row < rows.end && below < span.end,
{
    match rows_below(span, rows) {
        Some(inner) => row_below(&inner, row),
        None => None,
    }
}

/// ROW-WINDOW-2. A slice that is lent for a repeated page has, row by row, what the repetition has.
fn a_lent_slice_reads_as_the_repetition(page: &[u64], rows: &Range<usize>) -> (out: Option<Range<usize>>)
    ensures out matches Some(lent) ==> lent.end <= page@.len()
        && page@.subrange(lent.start as int, lent.end as int)
            == Seq::new((rows.end - rows.start) as nat, |at: int| page@[(rows.start + at) % page@.len() as int]),
{
    let out = repeated_rows(page.len(), rows);
    proof {
        if out is Some {
            let lent = out->0;
            let read = Seq::new((rows.end - rows.start) as nat, |at: int| page@[(rows.start + at) % page@.len() as int]);
            assert forall|at: int| 0 <= at < read.len() implies #[trigger] read[at] == page@[lent.start + at] by {
                let row = rows.start + at;
                assert(row % page@.len() as int == lent.start + (row - rows.start));
            }
            assert(page@.subrange(lent.start as int, lent.end as int) =~= read);
        }
    }
    out
}

}
