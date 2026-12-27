//! Composition laws for the decisions used by the production callers.

use crate::client_w33_step::counted;
use vstd::prelude::*;

verus! {

/// It does not matter in how many parts a time is measured, also where the clock has reached its last instant.
proof fn counting_on_twice_is_counting_on_once(from: i64, one: u64, other: u64)
    ensures counted(counted(from as int, one as int), other as int) == counted(from as int, one + other),
{
}

/// More measured time never leads to an earlier reading.
proof fn a_stopwatch_never_goes_back(from: i64, one: u128, other: u128)
    requires one <= other,
    ensures
        from <= counted(from as int, one as int),
        counted(from as int, one as int) <= counted(from as int, other as int),
{
}

/// Of two stopwatches that measured the same time, the one that began later does not read earlier.
proof fn a_later_start_never_reads_earlier(from: i64, later: i64, micros: u128)
    requires from <= later,
    ensures counted(from as int, micros as int) <= counted(later as int, micros as int),
{
}

}
