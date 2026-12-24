// What a pruning reader and an erasure rely on.

use crate::grain::{ceil, floor, is_ceil, is_floor};
use vstd::prelude::*;

verus! {

/// A range that is widened still covers every time that it covered.
fn a_widened_range_covers_its_times(from: i64, to: i64, at: i64, grain: i64)
    requires from <= at <= to,
{
    let (low, high) = (floor(from, grain), ceil(to, grain));
    assert(low <= at <= high);
}

/// The bound does not tell two times apart that no coarse time separates.
proof fn a_bound_hides_the_time_in_its_grain(a: i64, b: i64, low_a: i64, low_b: i64, high_a: i64, high_b: i64, grain: i64)
    requires
        is_floor(low_a, a, grain), is_floor(low_b, b, grain), is_ceil(high_a, a, grain), is_ceil(high_b, b, grain),
        a <= b,
    ensures low_b <= a ==> low_a == low_b, b <= high_a ==> high_a == high_b,
{
}

/// Widening what is widened changes nothing.
fn widening_twice_changes_nothing(micros: i64, grain: i64) {
    let low = floor(micros, grain);
    let again = floor(low, grain);
    assert(again == low);
    let high = ceil(micros, grain);
    let again = ceil(high, grain);
    assert(again == high);
}

}
