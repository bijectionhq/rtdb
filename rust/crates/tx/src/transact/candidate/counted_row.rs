//! How one row that a decision wrote changes the count of a range that the head answered.
//!
//! The head counted the row where it lay before the decision: at its own place, or at the place that the decision moved it
//! from. The Verus area `counted_row` proves the rule, and the link area of the same name binds it to Lean
//! `RTDB.Writer.PlacedMove.tally`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `vacated` and `head` say whether the row was in the range at the place it left and at the place it has, and `after`
/// whether it is in the range now.
// lean-link: counted_row = RTDB.Writer.PlacedMove.tally
pub open spec fn tallied(count: u64, vacated: bool, head: bool, after: bool) -> int {
    if vacated || head {
        if after || count == 0 { count as int } else { count - 1 }
    } else if after {
        count + 1
    } else {
        count as int
    }
}

} // verus!

/// `count` once one row that the decision wrote is counted as it stands now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out as int == if tallied(count, vacated, head, after) > u64::MAX {
            u64::MAX as int
        } else {
            tallied(count, vacated, head, after)
        },
))]
pub(super) fn recount(count: u64, vacated: bool, head: bool, after: bool) -> u64 {
    match (vacated || head, after) {
        (false, true) => if count < u64::MAX { count + 1 } else { count },
        (true, false) => if count > 0 { count - 1 } else { 0 },
        _ => count,
    }
}
