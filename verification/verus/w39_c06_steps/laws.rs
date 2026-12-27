//! Composition laws for the decisions used by the six production callers.

use vstd::prelude::*;

verus! {




/// An order that is given again later never takes time from the reader.
proof fn a_later_order_never_ends_a_grant_earlier(one: i64, other: i64, length: i64)
    requires one <= other,
    ensures region_recovery_w39_step::end_of(one, length) <= region_recovery_w39_step::end_of(other, length),
{
}

}
