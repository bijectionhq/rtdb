//! What a round of votes can show.

use crate::quorum_step::*;
use vstd::prelude::*;

verus! {

proof fn no_more_holders_than_members(accepted: Seq<u64>, end: u64, to: nat)
    ensures
        holders(accepted, end, to) <= to,
    decreases to,
{
    if to > 0 {
        no_more_holders_than_members(accepted, end, (to - 1) as nat);
    }
}

/// A round that too few open members answered shows no end at all.
fn a_short_round_shows_nothing(accepted: &[u64], quorum: usize)
    requires
        accepted@.len() < quorum,
{
    let shown = quorum_end(accepted, quorum);
    proof {
        if let Some(end) = shown {
            no_more_holders_than_members(accepted@, end, accepted@.len());
        }
    }
    assert(shown is None);
}

/// Of two sets that end at the same position the kept one stays, so a set is stored once.
fn an_equal_set_adds_nothing(end: u64)
{
    let more = reaches_past(Some(end), end);
    assert(!more);
}

}
