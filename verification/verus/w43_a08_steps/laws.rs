//! Consequences of the sealed-head and recovery grant checks.

use crate::cell_w43_step::within;
use vstd::prelude::*;

verus! {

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
