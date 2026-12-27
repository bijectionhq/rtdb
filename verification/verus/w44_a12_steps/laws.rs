//! Retention over successive scratch lookups.

use crate::scratch_w44_step::fits;
use vstd::prelude::*;

verus! {

/// Growth alone cannot bring an oversized allocation back into the cache.
proof fn successive_growth(first: usize, second: usize, limit: usize)
    requires first <= second,
    ensures
        (fits(first, limit) && fits(second, limit)) <==> fits(second, limit),
        !fits(first, limit) ==> !fits(second, limit),
{
}

/// With a fixed capacity, passing two retention checks is equivalent to passing the tighter limit.
proof fn successive_limits(capacity: usize, first: usize, second: usize)
    ensures
        (fits(capacity, first) && fits(capacity, second))
            <==> fits(capacity, if first <= second { first } else { second }),
{
}

}
