// The one rule by which two optional limits combine (`rtdb_value::tighter_limit::tighter_limit`).
use crate::tighter_limit::{tighter, tighter_limit};
use vstd::prelude::*;

verus! {

/// What a limit lets through. An absent one lets everything through.
pub open spec fn admits(limit: Option<i64>, at: i64) -> bool {
    limit matches Some(limit) ==> at <= limit
}

/// The result admits exactly what both limits admit, so it is wider than neither and no present limit is lost.
proof fn the_result_admits_what_both_admit(left: Option<i64>, right: Option<i64>)
    ensures
        forall|at: i64| #[trigger] admits(tighter(left, right), at) == (admits(left, at) && admits(right, at)),
        tighter(left, right) is None <==> left is None && right is None,
        tighter(left, right) == tighter(right, left),
{
}

/// Limits taken up one after the other combine as they do in one step.
proof fn the_order_of_limits_does_not_matter(a: Option<i64>, b: Option<i64>, c: Option<i64>)
    ensures tighter(tighter(a, b), c) == tighter(a, tighter(b, c)),
{
}

/// The law holds of the function that production calls.
pub fn a_present_limit_holds(left: Option<i64>, right: Option<i64>, at: i64) {
    let out = tighter_limit(left, right);
    proof { the_result_admits_what_both_admit(left, right); }
    assert(admits(out, at) == (admits(left, at) && admits(right, at)));
}

}
