//! What it takes for a seat to go on.

use crate::{contract::Law, settle_claims::*, settlement::Found};
use vstd::prelude::*;

verus! {

/// Every claim of a seat that goes on was settled by a read that found neither a loss nor a contradiction.
proof fn a_seat_goes_on_only_with_every_claim_read<'a, C: Copy>(goal: Goal<C>, i: int)
    requires
        <SettleClaims<'a, C> as Law<C, Settled, Result<(), Disagrees>>>::meets(goal, Ok(())),
        0 <= i < goal.claims.len(),
    ensures exists|settled: Settled| #[trigger] settles(goal.claims[i], settled)
        && (settled.found is Admitted || (settled.found is Excluded && !settled.acknowledged)),
{
    assert(judged_so(goal.claims[i], goal.seen, crate::settlement::Judged::Agrees));
}

}
