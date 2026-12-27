//! Composition laws for the obligations of derived copies and the visible bytes of lent spans.

use crate::{gather_w34_step as gather};
use vstd::prelude::*;

verus! {

/// Two views show the same bytes in either order.
proof fn the_order_of_views_shows_the_same_bytes(sum: usize, one: usize, other: usize, first: usize, both: usize)
    requires
        gather::joined(sum as int, Some(one)) == Some(first),
        gather::joined(first as int, Some(other)) == Some(both),
    ensures
        gather::joined(sum as int, Some(other)) matches Some(second)
            && gather::joined(second as int, Some(one)) == Some(both),
{
}

/// One more view hides no byte that was counted.
proof fn a_view_hides_nothing_counted(sum: usize, slice: Option<usize>)
    ensures gather::joined(sum as int, slice) matches Some(total) ==> sum <= total,
{
}

}
