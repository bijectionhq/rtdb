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
//! `lead_refuses` (`lead_refused`, Lean `Aggregates.leadRefused`, monotone in the row: `leadRefused_mono`).
//! `run_span` decides a run of rows inside one partition at its ends (`run_reads`, Lean `Aggregates.runReads`, whose
//! `runReads_iff` shows the ends decide every row): when the run reads as one span, its targets are consecutive, the
//! slice `window::shifted_span` reads. `lead_run_end` and `lag_run_start` give a run of rows the same decision at
//! once: the rows that read are exactly those before (`LEAD`) or from (`LAG`) the bound, which `window::shifted_runs`
//! uses to split a run into its NULLs and its targets. `row_number` numbers a row of its partition from 1 (`numbers`,
//! Lean `Aggregates.rowNumber`).

#![allow(unexpected_cfgs)]

use rtdb_value::truth::Order;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `LEAD` reads a row of the partition: the row `offset` places after `index` lies before `upper`.
// lean-link: window_target = RTDB.Query.Aggregates.leadReads
pub open spec fn lead_reads(upper: u64, index: u64, offset: u64) -> bool {
    index + offset < upper
}

/// `LAG` reads a row of the partition: the row `offset` places before `index` lies at or after `lower`.
// lean-link: window_target = RTDB.Query.Aggregates.lagReads
pub open spec fn lag_reads(lower: u64, index: u64, offset: u64) -> bool {
    lower + offset <= index
}

/// `ROW_NUMBER` numbers the row at `index` of a partition starting at `lower` by its 1-based position, `number`.
// lean-link: window_target = RTDB.Query.Aggregates.rowNumber
pub open spec fn numbers(lower: u64, index: u64, number: u64) -> bool {
    lower + number == index + 1
}

/// A `LEAD` whose target position passes the signed 64-bit range is refused, not read as NULL. Lean
/// `RTDB.Query.Aggregates.leadRefused` (link area `window_target`).
// lean-link: window_target = RTDB.Query.Aggregates.leadRefused
pub open spec fn lead_refused(index: u64, offset: u64) -> bool {
    index + offset > 9223372036854775807
}

/// A run of `len` rows from `start` of the partition `[lower, upper)` reads as one span, decided at its ends: by its
/// last row for `LEAD` (it reads and is not refused) and by its first row for `LAG`. Lean
/// `RTDB.Query.Aggregates.runReads`, where `runReads_iff` shows the ends decide every row of the run.
// lean-link: window_target = RTDB.Query.Aggregates.runReads
pub open spec fn run_reads(lead: bool, lower: u64, upper: u64, start: u64, len: u64, offset: u64) -> bool {
    1 <= len && lower <= start && start + len <= upper
        && (if lead {
            start + len - 1 + offset < upper && start + len - 1 + offset <= 9223372036854775807
        } else {
            lower + offset <= start
        })
}

/// Key comparisons already account for direction and null placement.
/// The last comparison always uses ascending input position.
// lean-link: window_target = RTDB.Query.PartitionedTopK.stableOrder
pub open spec fn stable_order(keys: Order, candidate: nat, cutoff: nat) -> Order {
    match keys {
        Order::Less => Order::Less,
        Order::Greater => Order::Greater,
        Order::Equal => if candidate < cutoff { Order::Less } else if cutoff < candidate { Order::Greater } else { Order::Equal },
    }
}

/// A partition with space takes every row. At capacity only a strict improvement replaces the worst.
// lean-link: window_target = RTDB.Query.PartitionedTopK.winsSlot
pub open spec fn wins_slot(held: nat, limit: nat, better: bool) -> bool {
    held < limit || (held == limit && 0 < held && better)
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

/// Both heap maintenance and the admission of a replacement use this order.
#[inline]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == stable_order(keys, candidate as nat, cutoff as nat),
))]
pub(crate) fn compare_candidate(keys: Order, candidate: usize, cutoff: usize) -> Order {
    match keys {
        Order::Equal => {
            if candidate == cutoff { Order::Equal }
            else if candidate < cutoff { Order::Less }
            else { Order::Greater }
        }
        Order::Less | Order::Greater => keys,
    }
}

/// The comparison includes arrival order, so a later tie cannot displace an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == wins_slot(held as nat, limit as nat, better),
))]
pub(crate) fn takes_candidate(held: usize, limit: usize, better: bool) -> bool {
    if held == limit { held != 0 && better } else { held < limit }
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

/// Whether `LEAD(x, offset)` at the row `index` is refused: its target position passes the signed 64-bit range.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == lead_refused(index, offset),
))]
pub fn lead_refuses(index: u64, offset: u64) -> bool {
    match index.checked_add(offset) {
        Some(target) => target > 9223372036854775807,
        None => true,
    }
}

/// The targets of a run of `len` rows from `start` within one partition `[lower, upper)`, as one span `[first, end)`
/// whose row `first + k` is the target of the run's row `start + k`, when every row of the run reads and no `LEAD` row
/// is refused (`run_reads`); `None` otherwise.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        match out {
            Some((first, end)) => run_reads(lead, lower, upper, start, len, offset) && end == first + len
                && forall|index: u64| #![trigger lead_reads(upper, index, offset)]
                    #![trigger lag_reads(lower, index, offset)]
                    start <= index < start + len ==> if lead {
                        lead_reads(upper, index, offset) && !lead_refused(index, offset)
                            && index + offset == first + (index - start)
                    } else {
                        lag_reads(lower, index, offset) && index - offset == first + (index - start)
                    },
            None => !run_reads(lead, lower, upper, start, len, offset),
        },
))]
pub fn run_span(lead: bool, lower: u64, upper: u64, start: u64, len: u64, offset: u64) -> Option<(u64, u64)> {
    if len == 0 || start < lower || upper < len || upper - len < start {
        return None;
    }
    let last = start + len - 1;
    if lead {
        match last.checked_add(offset) {
            Some(target) => if target < upper && target <= 9223372036854775807 {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert forall|index: u64| start <= index < start + len implies
                        lead_reads(upper, index, offset) && !lead_refused(index, offset)
                            && index + offset == (start + offset) + (index - start) by {}
                }
                Some((start + offset, target + 1))
            } else {
                None
            },
            None => None,
        }
    } else if offset <= start && lower <= start - offset {
        #[cfg(verus_keep_ghost)]
        proof! {
            assert forall|index: u64| start <= index < start + len implies
                lag_reads(lower, index, offset) && index - offset == (start - offset) + (index - start) by {}
        }
        Some((start - offset, last - offset + 1))
    } else {
        None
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

    #[test]
    fn only_a_key_tie_consults_the_global_arrival() {
        assert_eq!(compare_candidate(Order::Less, usize::MAX, 0), Order::Less);
        assert_eq!(compare_candidate(Order::Greater, 0, usize::MAX), Order::Greater);
        assert_eq!(compare_candidate(Order::Equal, 8, 9), Order::Less);
        assert_eq!(compare_candidate(Order::Equal, 9, 8), Order::Greater);
        assert_eq!(compare_candidate(Order::Equal, 8, 8), Order::Equal);
    }

    #[test]
    fn a_full_partition_replaces_only_its_worst_and_only_on_improvement() {
        assert!(!takes_candidate(0, 0, true));
        assert!(takes_candidate(0, 1, false));
        assert!(!takes_candidate(1, 1, false));
        assert!(takes_candidate(1, 1, true));
        assert!(!takes_candidate(2, 1, true));
        assert!(takes_candidate(usize::MAX, usize::MAX, true));
    }

    #[test]
    fn a_run_reads_as_one_span_exactly_when_every_row_reads() {
        assert_eq!(run_span(true, 0, 10, 2, 3, 4), Some((6, 9)));
        assert_eq!(run_span(true, 0, 10, 2, 3, 5), Some((7, 10)));
        assert_eq!(run_span(true, 0, 10, 2, 3, 6), None);
        assert_eq!(run_span(false, 4, 10, 6, 3, 2), Some((4, 7)));
        assert_eq!(run_span(false, 4, 10, 6, 3, 3), None);
        assert_eq!(run_span(true, 0, 10, 8, 3, 0), None);
        assert_eq!(run_span(true, 0, 10, 2, 0, 0), None);
        assert!(lead_refuses(1 << 62, 1 << 62));
        assert!(!lead_refuses(1 << 62, (1 << 62) - 1));
        assert!(lead_refuses(u64::MAX, 1));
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
