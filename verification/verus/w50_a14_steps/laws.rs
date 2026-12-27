//! Consequences of combining the memory fold, page walk and feed rules.

use crate::memory_w50_step::{opens, precedes};
use crate::reads_w50_step::expiry;
use crate::state_w50_step::{takes_image, unchanged};
use crate::submissions_w50_step::{FreshRoute, route};
use vstd::prelude::*;

verus! {

proof fn generation_change_precedes_rows(shape: bool, visibility: bool, at: u64, schema: u64, row: u64)
    requires schema < row,
    ensures
        !unchanged(shape, visibility, false),
        precedes(Some((at, schema)), Some((at, row))),
        !opens(Some(at), at),
{
}

proof fn later_expiry_cannot_revive_a_carried_image(cut: i64, latest: Option<i64>, deadline: i64, taken: bool)
    requires deadline <= cut,
    ensures !takes_image(true, taken, true, expiry(cut, latest) < deadline),
{
}

proof fn resolution_requires_fresh_scope(admitted: bool, in_scope: bool)
    requires route(admitted, in_scope) == FreshRoute::Resolve,
    ensures admitted && in_scope,
{
}

}
