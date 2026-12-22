// What the time rules of a session's claim give (Lean `RTDB.Writer.SessionClaim`).
use crate::claim_step::{boundary, crosses_boundary};
use vstd::prelude::*;

verus! {

/// Without a boundary between the read and the commit, a version is valid at both instants or at neither.
pub fn a_quiet_span_shows_the_same_version(start: i64, end: i64, lower: i64, upper: i64)
    requires start <= end,
{
    if !crosses_boundary(start, end, lower, upper) {
        assert((lower <= start && start < upper) == (lower <= end && end < upper));
    }
}

/// A claim judged once and judged again later misses no boundary: the two spans together are the whole span.
proof fn spans_compose(start: i64, split: i64, end: i64, lower: i64, upper: i64)
    requires start <= split <= end,
    ensures boundary(start, end, lower, upper) == (boundary(start, split, lower, upper) || boundary(split, end, lower, upper)),
{
}

}
