// What a range read and a range retraction rely on.

use crate::time_rows::{ascending, rows_within, spans};
use std::ops::Range;
use vstd::prelude::*;

verus! {

/// The rows are exactly those in the range.
pub proof fn the_rows_are_those_in_the_range(timestamps: Seq<i64>, t0: i64, t1: i64, rows: Range<usize>, i: int)
    requires spans(timestamps, t0, t1, rows), 0 <= i < timestamps.len(),
    ensures rows.start <= i < rows.end <==> t0 <= timestamps[i] <= t1,
{
    assert(i < rows.start <==> timestamps[i] < t0);
    assert(i < rows.end <==> timestamps[i] <= t1);
}

/// Two ranges that meet read each row of the whole range once.
fn adjacent_ranges_join(timestamps: &[i64], t0: i64, middle: i64, t1: i64)
    requires ascending(timestamps@), t0 <= middle < t1,
{
    let whole = rows_within(timestamps, t0, t1);
    let first = rows_within(timestamps, t0, middle);
    let second = rows_within(timestamps, (middle + 1) as i64, t1);
    proof {
        let count = timestamps@.len() as int;
        if first.end < second.start {
            assert(timestamps@[first.end as int] > middle);
            assert(timestamps@[first.end as int] < middle + 1);
        }
        if second.start < first.end {
            assert(timestamps@[second.start as int] >= middle + 1);
            assert(timestamps@[second.start as int] <= middle);
        }
        if whole.start < first.start { assert(timestamps@[whole.start as int] < t0); }
        if first.start < whole.start { assert(timestamps@[first.start as int] < t0); }
        if whole.end < second.end { assert(timestamps@[whole.end as int] <= t1); }
        if second.end < whole.end { assert(timestamps@[second.end as int] <= t1); }
    }
    assert(whole.start == first.start && first.end == second.start && second.end == whole.end);
}

}
