//! Composition laws for the walk below a seat.

use crate::consumed_w36_step;
use vstd::prelude::*;

verus! {

/// The walk stops at the end that a predecessor names unless it goes on from an empty segment.
proof fn a_named_end_is_not_passed_over<S, E>(empty: Option<S>, end: E)
    ensures
        empty is None <==> consumed_w36_step::stands_below(empty, end) == consumed_w36_step::Below::<S, E>::End(end),
{
}

}
