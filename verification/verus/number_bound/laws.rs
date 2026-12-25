//! The numbers of a partition's rows and their places.

use crate::number_bound::{Compared, first_rows, keeps};
use vstd::prelude::*;

verus! {

/// NUMBER-BOUND-1. The row at `place` of its partition has the number `place + 1` (Lean `Aggregates.rowNumber`). The bound
/// keeps it exactly where the test does.
fn the_first_rows_are_the_kept_ones(test: Compared, number_first: bool, bound: i64, place: u64) -> (kept: Option<bool>)
    ensures kept matches Some(kept) ==> kept == keeps(test, number_first, bound as int, place + 1),
{
    match first_rows(test, number_first, bound) {
        Some(count) => Some(place < count),
        None => None,
    }
}

}
