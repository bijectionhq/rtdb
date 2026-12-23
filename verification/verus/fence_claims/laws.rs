// Who holds a fence when a submission applies.

use crate::claims::{judged_round, Observed, Refused};
use vstd::prelude::*;

verus! {

/// Two submissions that claim one fence at different values are not both admitted at one predecessor.
pub proof fn two_holders_are_never_both_admitted(left: Seq<Observed>, right: Seq<Observed>, i: int, j: int)
    requires
        judged_round(left, None), judged_round(right, None),
        0 <= i < left.len(), 0 <= j < right.len(),
        left[i].current == right[j].current,
    ensures left[i].claimed == right[j].claimed,
{
}

/// A fence that moved past a holder, or that is sealed, refuses every submission with the holder's claim, wherever the claim
/// stands among the others.
pub proof fn a_moved_fence_refuses_its_old_holder(claims: Seq<Observed>, i: int, out: Option<(usize, Refused)>)
    requires
        judged_round(claims, out), 0 <= i < claims.len(),
        claims[i].current matches Some(current) ==> claims[i].claimed < current,
    ensures out matches Some((at, _)) && at <= i,
{
}

}
