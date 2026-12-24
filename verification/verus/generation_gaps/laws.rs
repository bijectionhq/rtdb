use crate::gaps::{gaps, holds};
use vstd::prelude::*;

verus! {

/// A position that no range certifies is in a gap, so the incident of the drop names it.
fn an_uncertified_position_is_named(certified: &[(u64, u64)], end: u64, Ghost(at): Ghost<int>)
    requires
        1 <= at <= end,
        !holds(certified@, at),
{
    let named = gaps(certified, end);
    assert(holds(named@, at));
}

/// Without a gap every position up to the end is certified.
fn no_gap_means_that_everything_is_certified(certified: &[(u64, u64)], end: u64, Ghost(at): Ghost<int>)
    requires 1 <= at <= end,
{
    let named = gaps(certified, end);
    if named.len() == 0 {
        assert(holds(certified@, at) || holds(named@, at));
        assert(!holds(named@, at));
        assert(holds(certified@, at));
    }
}

}
