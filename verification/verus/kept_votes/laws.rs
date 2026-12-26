//! How retained votes advance.

use crate::quorum_step::*;
use vstd::prelude::*;

verus! {

/// Of two sets that end at the same position the kept one stays, so a set is stored once.
fn an_equal_set_adds_nothing(end: u64)
{
    let more = reaches_past(Some(end), end);
    assert(!more);
}

}
