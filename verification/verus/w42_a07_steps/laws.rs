//! Deadline order, prefix accounting and repeated hold handoffs.

use crate::{
    partner_node_w42_step as timer,
    unconfirmed_holds_w42_step::{Handoff, accepts},
    values_w42_step as scratch,
};
use vstd::prelude::*;

verus! {

/// Arming two imports in timestamp order cannot reverse their due slots.
proof fn due_order(a: i64, b: i64, first: i64, second: i64)
    requires a <= b, timer::in_millisecond(first, a), timer::in_millisecond(second, b),
    ensures first <= second,
{
}

/// Only an incomplete first read incurs the second charge, for exactly the selected prefix.
proof fn charges_compose(length: u64, width: u64, prefix: u64)
    ensures
        scratch::first(length, width) <= width,
        scratch::first(length, width) <= length,
        (scratch::copy(length, width, prefix) is None) <==> length <= width,
        length > width ==> scratch::first(length, width) == width
            && scratch::copy(length, width, prefix) == Some(prefix),
{
}

/// Once inserted, a retry cannot reintroduce units even if the authority has since decided.
proof fn repeated_handoff(finalized: bool, later: bool, first: Handoff, retry: Handoff)
    requires accepts(false, finalized, first), accepts(true, later, retry),
    ensures
        (first is Released) <==> finalized,
        (first is KeepUnits) <==> !finalized,
        retry is Known,
{
}

}
