//! The numbers of a partition's rows and their places.

use crate::number_bound::{Compared, first_rows, is_upper, keeps, partition_limit};
use crate::physical_step::{WindowNumericOrder, WindowNumericOrderColumn, WindowRowNumberLimit, numeric_order, replayable_limit};
use vstd::prelude::*;

verus! {

/// NUMBER-BOUND-1. The row at `place` of its partition has the number `place + 1` (Lean `Aggregates.rowNumber`). The bound
/// keeps it exactly where the test does.
fn the_first_rows_are_the_kept_ones(test: Compared, number_first: bool, bound: i64, place: u64) -> (kept: Option<bool>)
    ensures
        kept is Some <==> (is_upper(test, number_first) && keeps(test, number_first, bound as int, 1)),
        kept matches Some(kept) ==> kept == keeps(test, number_first, bound as int, place + 1),
{
    match first_rows(test, number_first, bound) {
        Some(count) => Some(place < count),
        None => None,
    }
}

/// The physical limit exists exactly for a bounded partition, a complete order and a replayable input.
/// The returned heap reads the written keys in order, including both null placements.
/// Lean `Windows.window_number_prefix` uses the last clause to recover the entire filtered answer.
fn the_heap_needs_the_entire_order(
    test: Compared, number_first: bool, bound: i64, tested: u32, numbered: u32, keys: usize,
    width: usize, first: Option<WindowNumericOrderColumn>, second: Option<WindowNumericOrderColumn>, replayable: bool,
) -> (out: Option<WindowRowNumberLimit>)
    ensures
        out is Some <==> (tested == numbered && keys > 0 && is_upper(test, number_first)
            && keeps(test, number_first, bound as int, 1)
            && !keeps(test, number_first, bound as int, usize::MAX + 1)
            && replayable && first is Some && (width == 1 || (width == 2 && second is Some))),
        out matches Some(limit) ==> 0 < limit.count,
        out matches Some(limit) ==> match limit.order {
            WindowNumericOrder::Single(cols) => width == 1 && first == Some(cols@[0]),
            WindowNumericOrder::Pair(cols) => width == 2 && first == Some(cols@[0]) && second == Some(cols@[1]),
        },
        out matches Some(limit) ==> forall|place: nat|
            #[trigger] keeps(test, number_first, bound as int, (place + 1) as int) == (place < limit.count),
{
    let Some(count) = partition_limit(tested, numbered, keys, test, number_first, bound) else { return None };
    let Some(order) = numeric_order(width, first, second) else { return None };
    replayable_limit(count, order, replayable)
}

}
