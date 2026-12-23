use crate::bound_cutoff::row_before;
use crate::bound_tie::covers;
use crate::truth::Order;
use vstd::prelude::*;

verus! {

/// A cutoff row that stops a run against the first bound stops it against each bound that the first one covers.
pub proof fn a_stop_holds_for_every_head(descending: bool, row: Option<u128>, first: Option<u128>, other: Option<u128>)
    requires
        covers(descending, first, other),
        row_before(descending, Order::Equal, row, first),
    ensures row_before(descending, Order::Equal, row, other),
{
}

/// The first of several bounds is found by comparing two at a time, in any order.
pub proof fn covers_is_a_total_order(descending: bool, a: Option<u128>, b: Option<u128>, c: Option<u128>)
    ensures
        covers(descending, a, b) || covers(descending, b, a),
        covers(descending, a, b) && covers(descending, b, c) ==> covers(descending, a, c),
        covers(descending, a, b) && covers(descending, b, a) ==> a == b,
{
}

}
