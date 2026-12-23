// What a raise of the history floor keeps (`spec/history.allium` `RaiseFloor`, `rtdb_writer` `raise_floor`).
use crate::raise_step::{clamps_further, lowest, raise_end, unfinished};
use vstd::prelude::*;

verus! {

proof fn the_lowest_is_below_each(holds: Seq<u64>, n: int, j: int)
    requires 0 <= j < n <= holds.len(),
    ensures lowest(holds, n) is Some, lowest(holds, n)->0 <= holds[j],
    decreases n,
{
    if j < n - 1 {
        the_lowest_is_below_each(holds, n - 1, j);
    }
}

/// A raise that weighs every hold ends at or below each of them, and never past what was asked.
pub fn a_raise_never_passes_a_hold(requested: u64, holds: &[u64]) {
    let mut clamp: Option<u64> = None;
    let mut i = 0;
    while i < holds.len()
        invariant i <= holds.len(), clamp == lowest(holds@, i as int),
        decreases holds.len() - i,
    {
        if clamps_further(clamp, holds[i]) { clamp = Some(holds[i]); }
        i += 1;
    }
    let end = raise_end(requested, clamp);
    assert(end <= requested);
    assert forall|j: int| 0 <= j < holds.len() implies end <= holds[j] by {
        the_lowest_is_below_each(holds@, holds.len() as int, j);
    }
}

/// A finished raise is in force at the head and in the newest root.
pub fn a_finished_raise_is_in_both_places(end: u64, in_force: u64, root: Option<u64>) {
    if !unfinished(end, in_force, root) {
        assert(end <= in_force && root is Some && end <= root->0);
    }
}

}
