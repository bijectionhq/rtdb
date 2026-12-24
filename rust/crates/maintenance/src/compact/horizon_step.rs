#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
    // lean-link: compaction_step = RTDB.Repr.Merge.closedByHorizon
    pub open spec fn cell_closed_by_horizon(lower: int, upper: int, system_to: int, horizon: int) -> bool {
        lower >= upper || (system_to < 9_223_372_036_854_775_807 && system_to <= horizon)
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == cell_closed_by_horizon(lower as int, upper as int, system_to as int, horizon as int),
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
