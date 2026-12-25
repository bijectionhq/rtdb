// What a writer of frames relies on: a frame that keeps to the limit fits each of its columns.

use crate::column_type::ColumnTree;
use crate::run_limit::{counts, most_rows};
use vstd::prelude::*;

verus! {

/// RUN-LIMIT-1: a frame that keeps to the smaller limit of two columns can be counted by both of them.
fn a_frame_fits_both_columns(a: &ColumnTree<'_>, b: &ColumnTree<'_>, rows: usize) -> (out: usize)
    ensures out <= rows, counts(*a, out), counts(*b, out),
{
    let mut most = most_rows(a);
    let other = most_rows(b);
    if other < most { most = other; }
    if rows < most { rows } else { most }
}

}
