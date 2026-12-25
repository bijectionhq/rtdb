//! A move that its destination cannot adopt is ordered ever more rarely.

use crate::balance_rest::*;
use vstd::prelude::*;

verus! {

/// **A database that came back is not ordered away at once.** Right after its source took it back the move waits.
fn a_move_given_back_waits(held: Option<GivenBack>, now: i64)
    requires 0 <= now < i64::MAX - LONGEST_MILLIS,
{
    let next = again(held, now);
    let ordered = may_order(Some(next), now);
    assert(!ordered);
}

/// **The wait never shrinks while the move goes on failing.** Each time in a row waits at least as long as the one before.
fn the_wait_never_shrinks(held: Option<GivenBack>, first: i64)
    requires 0 <= first < i64::MAX - 2 * LONGEST_MILLIS,
{
    let one = again(held, first);
    let two = again(Some(one), one.until);
    assert(two.until - one.until >= one.until - first);
}

}
