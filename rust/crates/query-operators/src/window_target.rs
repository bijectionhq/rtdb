//! Which row LEAD and LAG read: the decision every window path makes for one output row.
//!
//! A row at position `index` of a sorted partition `[lower, upper)` reads, for `LEAD(x, offset)`, the row `offset`
//! places after it and, for `LAG(x, offset)`, the row `offset` places before it, and NULL when that row lies outside
//! the partition (`lead_reads`, `lag_reads`). The target never leaves the partition, so no window answer reads a row
//! of another partition, and `LAG` by the same offset leads back to the row `LEAD` came from.
//!
//! Lean `RTDB.Query.Aggregates` states the same targets (`leadReads`/`leadTarget`, `lagReads`/`lagTarget`) and proves
//! a target stays within its partition (`leadTarget_within`, `lagTarget_within`) and `LAG` undoes `LEAD`
//! (`lag_undoes_lead`). Verus area `window_target` checks the code against the specs, and link area `window_target`
//! proves the specs equal to the Lean decisions. The refusal of a `LEAD` offset past the signed 64-bit range is
//! separate (`window::refuse_offset`). `lead_run_end` and `lag_run_start` give a run of rows the same decision at
//! once: the rows that read are exactly those before (`LEAD`) or from (`LAG`) the bound, which `window::shifted_runs`
//! uses to split a run into its NULLs and its targets. `row_number` numbers a row of its partition from 1 (`numbers`,
//! Lean `Aggregates.rowNumber`).

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `LEAD` reads a row of the partition: the row `offset` places after `index` lies before `upper`.
pub open spec fn lead_reads(upper: u64, index: u64, offset: u64) -> bool {
    index + offset < upper
}

/// `LAG` reads a row of the partition: the row `offset` places before `index` lies at or after `lower`.
pub open spec fn lag_reads(lower: u64, index: u64, offset: u64) -> bool {
    lower + offset <= index
}

/// `ROW_NUMBER` numbers the row at `index` of a partition starting at `lower` by its 1-based position, `number`.
pub open spec fn numbers(lower: u64, index: u64, number: u64) -> bool {
    lower + number == index + 1
}

}

/// The row `LEAD(x, offset)` reads for the row at `index` of a partition ending before `upper`, `None` (NULL) when it
/// lies outside the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lead_reads(upper, index, offset) ==> out == Some((index + offset) as u64),
        !lead_reads(upper, index, offset) ==> out == Option::<u64>::None,
))]
pub fn lead(upper: u64, index: u64, offset: u64) -> Option<u64> {
    match index.checked_add(offset) {
        Some(target) => if target < upper { Some(target) } else { None },
        None => None,
    }
}

/// The row `LAG(x, offset)` reads for the row at `index` of a partition starting at `lower`, `None` (NULL) when it
/// lies outside the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        lag_reads(lower, index, offset) ==> out == Some((index - offset) as u64),
        !lag_reads(lower, index, offset) ==> out == Option::<u64>::None,
))]
pub fn lag(lower: u64, index: u64, offset: u64) -> Option<u64> {
    if offset <= index && lower <= index - offset { Some(index - offset) } else { None }
}

/// The `ROW_NUMBER` of the row at `index` of a partition starting at `lower`: its 1-based position in the partition.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        lower <= index,
        index < u64::MAX,
    ensures
        1 <= out,
        numbers(lower, index, out),
))]
pub fn row_number(lower: u64, index: u64) -> u64 {
    index - lower + 1
}

/// The end of the rows of `[start, end)` whose `LEAD(x, offset)` reads a row of a partition ending before `upper`.
/// The rows that read are a prefix of the run: a row reads exactly when it lies before the returned bound, so a span of
/// rows takes its targets, and its trailing NULLs, from the same decision `lead` makes row by row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures
        start <= out <= end,
        forall|index: u64| #![trigger lead_reads(upper, index, offset)]
            start <= index < end ==> (lead_reads(upper, index, offset) <==> index < out),
))]
pub fn lead_run_end(upper: u64, start: u64, end: u64, offset: u64) -> u64 {
    match upper.checked_sub(offset) {
        Some(limit) => if limit <= start { start } else if limit < end { limit } else { end },
        None => start,
    }
}

/// The start of the rows of `[start, end)` whose `LAG(x, offset)` reads a row of a partition starting at `lower`.
/// The rows that read are a suffix of the run: a row reads exactly when it lies at or after the returned bound, so a
/// span of rows takes its leading NULLs and its targets from the same decision `lag` makes row by row.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires start <= end,
    ensures
        start <= out <= end,
        forall|index: u64| #![trigger lag_reads(lower, index, offset)]
            start <= index < end ==> (lag_reads(lower, index, offset) <==> out <= index),
))]
pub fn lag_run_start(lower: u64, start: u64, end: u64, offset: u64) -> u64 {
    match lower.checked_add(offset) {
        Some(limit) => if limit <= start { start } else if limit < end { limit } else { end },
        None => end,
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_target_stays_in_its_partition_and_lag_undoes_lead() {
        assert_eq!(lead(10, 3, 2), Some(5));
        assert_eq!(lead(10, 8, 2), None);
        assert_eq!(lead(u64::MAX, u64::MAX - 1, 2), None);
        assert_eq!(lag(4, 7, 3), Some(4));
        assert_eq!(lag(4, 6, 3), None);
        assert_eq!(lag(0, 1, 2), None);
        for index in 4..10 {
            for offset in 0..8 {
                if let Some(target) = lead(10, index, offset) {
                    assert_eq!(lag(4, target, offset), Some(index));
                }
            }
        }
    }

    #[test]
    fn row_numbers_start_at_one_in_each_partition() {
        assert_eq!(row_number(4, 4), 1);
        assert_eq!(row_number(4, 9), 6);
        assert_eq!(row_number(0, 0), 1);
    }

    /// Control for the span path: a run's bound splits its rows exactly where the per-row decision changes.
    #[test]
    fn a_run_bound_is_the_per_row_decision() {
        for (lower, upper) in [(0, 10), (4, 10), (3, 3)] {
            for (start, end) in [(lower, upper), (lower + 1, upper), (lower, lower)].into_iter().filter(|(s, e)| s <= e) {
                for offset in [0, 1, 3, 9, 11, u64::MAX] {
                    let lead_end = lead_run_end(upper, start, end, offset);
                    let lag_start = lag_run_start(lower, start, end, offset);
                    for index in start..end {
                        assert_eq!(lead(upper, index, offset).is_some(), index < lead_end);
                        assert_eq!(lag(lower, index, offset).is_some(), lag_start <= index);
                    }
                }
            }
        }
    }
}
