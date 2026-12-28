//! Observed versions and writer retries.

use crate::answers_w40_step;
use vstd::prelude::*;

verus! {

/// A page with no versions passes only where none was to be checked.
proof fn an_unchecked_page_was_asked_nothing<E, T>(expected: Option<E>, checks: bool)
    requires answers_w40_step::met(expected, checks, None::<T>) is Unasked,
    ensures expected is None || !checks,
{
}

}
