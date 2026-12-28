#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: compaction_step = RTDB.Repr.Merge.lastPrunable
    pub open spec fn last_prunable_spec(first: Option<i64>) -> Option<i64> {
        match first {
            None => None,
            Some(time) => if i64::MIN < time { Some((time - 1) as i64) } else { None },
        }
    }

    // lean-link: compaction_step = RTDB.Repr.Merge.closedByHorizon
    pub open spec fn cell_closed_by_horizon(lower: int, upper: int, system_to: int, horizon: int) -> bool {
        lower >= upper || (system_to < 9_223_372_036_854_775_807 && system_to <= horizon)
    }

    // lean-link: compaction_step = RTDB.Repr.Merge.canReadCell
    pub open spec fn visible_cell(lower: int, upper: int, start: int, end: int) -> bool {
        lower < upper && start < end
    }
}

/// Versions superseded exactly at the first readable instant still belong to the history.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == last_prunable_spec(first)))]
pub(crate) fn last_prunable(first: Option<i64>) -> Option<i64> {
    match first {
        None => None,
        Some(time) => time.checked_sub(1),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == cell_closed_by_horizon(lower as int, upper as int, system_to as int, horizon as int),
        horizon < i64::MAX ==> out == !visible_cell(lower as int, upper as int, horizon as int, system_to as int),
))]
pub fn system_cell_closed(lower: i64, upper: i64, system_to: i64, horizon: i64) -> bool {
    lower >= upper || (system_to < i64::MAX && system_to <= horizon)
}

/// The horizon that a merge of `taken` files of a table with `live` files may leave versions out under. A merge that leaves
/// a file unread has none: that file can hold the retraction of a version left out, or a version that a retraction left out
/// still hides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some ==> horizon is Some && out->0 == horizon->0 && taken == live,
    taken == live ==> out == horizon,
))]
pub fn horizon_of_whole<H>(horizon: Option<H>, taken: usize, live: usize) -> Option<H> {
    if taken == live { horizon } else { None }
}

#[cfg(test)]
mod tests {
    use super::{last_prunable, system_cell_closed};

    #[test]
    fn only_a_replacement_strictly_before_the_first_readable_time_closes_a_cell() {
        assert_eq!(last_prunable(None), None);
        assert_eq!(last_prunable(Some(i64::MIN)), None);
        assert_eq!(last_prunable(Some(i64::MIN + 1)), Some(i64::MIN));
        assert_eq!(last_prunable(Some(i64::MAX)), Some(i64::MAX - 1));
        let Some(last) = last_prunable(Some(0)) else { panic!("zero has a predecessor") };
        assert!(system_cell_closed(0, 1, -1, last));
        assert!(!system_cell_closed(0, 1, 0, last));
    }
}
