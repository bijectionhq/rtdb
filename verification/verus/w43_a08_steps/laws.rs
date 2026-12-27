//! Consequences of the sealed-head and recovery grant checks.

use crate::{
    cell_w43_step::within,
    pool_feed_w43_step::{Opening, linked},
};
use vstd::prelude::*;

verus! {

proof fn reopening_requires_the_named_evidence(birth: bool, checkpoint: Option<bool>)
    ensures
        linked(Opening::Birth(birth)) == birth,
        linked(Opening::Checkpoint(checkpoint)) <==> checkpoint == Some(true),
        !linked(Opening::Segment),
{
}

/// A database may not take the entire Cell grant, even when the locator fits.
proof fn grant_and_locator(scope_equal: bool, scope_below: bool, locator_equal: bool, locator_below: bool)
    requires
        !(scope_equal && scope_below),
        !(locator_equal && locator_below),
    ensures
        (within(scope_equal, scope_below) && !scope_equal && within(locator_equal, locator_below))
            <==> (scope_below && (locator_equal != locator_below)),
{
}

}
