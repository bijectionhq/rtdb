//! How retained votes advance.

use crate::quorum_step::*;
use vstd::prelude::*;

verus! {

fn a_last_set_uses_the_remaining_slot(count: usize, limit: usize, bytes: usize, tail: usize)
    -> (out: Option<bool>)
    requires count + 1 == limit, 0 < bytes, tail < bytes,
    ensures out == if tail == 0 { Some(false) } else { None },
{
    let read = next_set(count, limit, bytes);
    assert(read == Some(true));
    next_set(count + 1, limit, tail)
}

/// Of two sets that end at the same position the kept one stays, so a set is stored once.
fn an_equal_set_adds_nothing(end: u64)
{
    let more = reaches_past(Some(end), end);
    assert(!more);
}

}
