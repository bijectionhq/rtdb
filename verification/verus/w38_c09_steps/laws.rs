//! Composition laws for the decisions used by the production callers.

use crate::analytical_step::{Seen, page_limit, seen, time_of};
use crate::cancellation::{CancelAuthority, CancelObligation, owed};
use crate::upload_step::{CancelSettlement, cancelled};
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

/// A reply without an observed version never passes for one that names a version, not even the version of its own cut.
proof fn an_absence_is_never_read_as_a_version(version: u64, at: u64)
    ensures seen(None, at) != seen(Some(version), at), seen(None, at) == Seen::NoneThrough(at),
{
}

/// Only the position before the first commit has no time.
proof fn only_the_first_position_has_no_time(at: u64, micros: i64)
    ensures time_of(at, micros) is None <==> at == 0,
{
}

/// The end of admission discharges no provider handle.
proof fn closure_discharges_nothing(one: CancelAuthority, other: CancelAuthority, settlement: CancelSettlement)
    ensures owed(one, settlement) is PhysicallyDischarged <==> owed(other, settlement) is PhysicallyDischarged,
{
}

/// Without a fence of the provider, only the proof that this very upload landed discharges it.
proof fn an_unfenced_upload_stays_owed(authority: CancelAuthority, present: bool, same_content: bool, own: bool)
    requires !(authority is Open), !(present && same_content && own),
    ensures owed(authority, cancelled(false, present, same_content, own)) == CancelObligation::LogicallyClosedPhysicalOwed,
{
}

/// A fence of the provider discharges the upload, whatever the read-back shows.
proof fn a_fenced_upload_is_discharged(authority: CancelAuthority, present: bool, same_content: bool, own: bool)
    ensures owed(authority, cancelled(true, present, same_content, own)) is PhysicallyDischarged,
{
}

}
