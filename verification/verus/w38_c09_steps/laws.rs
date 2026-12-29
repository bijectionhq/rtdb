//! Composition laws for the decisions used by the production callers.

use crate::analytical_step::{is_of_page, page_limit, time_of};
use crate::upload_step::cancelled;
use vstd::prelude::*;

verus! {

/// A page that asks for the limit it was given gets the same limit.
proof fn a_granted_limit_is_granted_again(asked: Option<u64>, ceiling: usize)
    ensures page_limit(asked, ceiling) matches Some(limit) ==> page_limit(Some(limit as u64), ceiling) == Some(limit),
{
}

/// A lower ceiling never lets a page grow.
proof fn a_lower_ceiling_grants_no_more(asked: Option<u64>, low: usize, high: usize)
    requires low <= high,
    ensures page_limit(asked, low) matches Some(limit) ==>
        (page_limit(asked, high) matches Some(wider) && limit <= wider),
{
}

/// Even matching database and table names cannot authorize a reply at a different cut.
fn a_reply_names_the_requested_cut(position: u64, at: u64) -> (accepted: bool)
    ensures accepted <==> position == at,
{
    is_of_page(true, position, at, true)
}

/// An absent object discharges the upload obligation only after a fence.
proof fn absence_requires_a_fence(fenced: bool, same: bool, own: bool)
    ensures
        cancelled(fenced, false, same, own) is Abandoned <==> fenced,
        cancelled(fenced, false, same, own) is Pending <==> !fenced,
{
}

/// Only the position before the first commit has no time.
proof fn only_the_first_position_has_no_time(at: u64, micros: i64)
    ensures time_of(at, micros) is None <==> at == 0,
{
}

}
