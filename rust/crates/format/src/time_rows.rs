//! Which rows of an ascending timestamp column lie in an inclusive range.
//!
//! [`rows_within`] finds them by two cuts. No row in the range is left out and no other row is given. The rows before
//! the range's first cut are earlier than it, also where the range holds no row, so a scan over several pages can add up
//! the places of each. `verification/verus/time_rows` mounts this file.

#![allow(unexpected_cfgs)]

use std::ops::Range;

use rtdb_value::algebra::cut;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn ascending(timestamps: Seq<i64>) -> bool {
    forall|i: int, j: int| 0 <= i <= j < timestamps.len() ==> #[trigger] timestamps[i] <= #[trigger] timestamps[j]
}

/// `rows` starts after the timestamps before `t0` and ends after those up to `t1`.
pub open spec fn spans(timestamps: Seq<i64>, t0: i64, t1: i64, rows: Range<usize>) -> bool {
    &&& forall|i: int| 0 <= i < timestamps.len() ==> (i < rows.start <==> #[trigger] timestamps[i] < t0)
    &&& forall|i: int| 0 <= i < timestamps.len() ==> (i < rows.end <==> #[trigger] timestamps[i] <= t1)
}

}

/// The rows whose timestamp is in the inclusive `[t0, t1]`. `0..0` for a range that ends before it starts.
#[cfg_attr(verus_keep_ghost, verus_spec(rows =>
    ensures
        rows.start <= rows.end <= timestamps@.len(),
        t0 > t1 ==> rows.start == 0 && rows.end == 0,
        ascending(timestamps@) && t0 <= t1 ==> spans(timestamps@, t0, t1, rows),
))]
pub fn rows_within(timestamps: &[i64], t0: i64, t1: i64) -> Range<usize> {
    if t0 > t1 { return 0..0; }
    #[cfg(verus_keep_ghost)]
    proof_decl! {
        let ghost early: cut::Test<i64> = |ts: i64| ts < t0;
        let ghost reached: cut::Test<i64> = |ts: i64| ts <= t1;
    }
    let before = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (*ts < t0)))]
        |ts: &i64| -> bool { *ts < t0 }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(early) }
    let start = cut::partition_point(timestamps, before);
    let through = {
        #[cfg_attr(verus_keep_ghost, verus_spec(held => ensures held == (*ts <= t1)))]
        |ts: &i64| -> bool { *ts <= t1 }
    };
    #[cfg(verus_keep_ghost)]
    proof_with! { Ghost(reached) }
    let end = cut::partition_within(timestamps, start, timestamps.len(), through);
    #[cfg(verus_keep_ghost)]
    proof! {
        if ascending(timestamps@) {
            let count = timestamps@.len() as int;
            assert(cut::descends(timestamps@, early, 0, count));
            assert(cut::descends(timestamps@, reached, start as int, count));
            assert forall|i: int| 0 <= i < count implies (i < start <==> #[trigger] timestamps@[i] < t0) by {
                if i < start { assert(early(timestamps@[i])); } else { assert(!early(timestamps@[i])); }
            }
            assert forall|i: int| 0 <= i < count implies (i < end <==> #[trigger] timestamps@[i] <= t1) by {
                if i < start {
                    assert(early(timestamps@[i]));
                } else if i < end {
                    assert(reached(timestamps@[i]));
                } else {
                    assert(!reached(timestamps@[i]));
                }
            }
        }
    }
    start..end
}

#[cfg(test)]
mod tests {
    use super::rows_within;

    #[test]
    fn a_range_takes_every_equal_timestamp_and_no_other_row() {
        let timestamps = [-5, 0, 0, 0, 7, i64::MAX];
        for t0 in [i64::MIN, -5, -1, 0, 1, 7, 8, i64::MAX] {
            for t1 in [i64::MIN, -5, -1, 0, 1, 7, 8, i64::MAX] {
                let rows = rows_within(&timestamps, t0, t1);
                let expected: Vec<usize> = (0..timestamps.len()).filter(|&i| t0 <= timestamps[i] && timestamps[i] <= t1).collect();
                assert_eq!(rows.collect::<Vec<_>>(), expected, "{t0}..={t1}");
            }
        }
        assert_eq!(rows_within(&timestamps, 1, 6), 4..4);
        assert_eq!(rows_within(&timestamps, 6, 1), 0..0);
        assert_eq!(rows_within(&[], 0, 1), 0..0);
    }
}
