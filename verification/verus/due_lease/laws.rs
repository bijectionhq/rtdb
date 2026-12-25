// What the holder of a claim relies on against the next node.
use crate::lease_step::{spent, unused};
use vstd::prelude::*;

verus! {

/// While the holder goes on, no node whose clock is at most `apart` ahead of the holder's finds the claim run out.
fn no_node_takes_a_claim_that_its_holder_still_uses(at: i64, now: i64, other: i64, ceiling: u64, apart: u64)
    requires 0 <= now, apart <= 1_000_000_000, ceiling <= 1_000_000_000, other <= now + apart,
{
    let kept = unused(ceiling, apart);
    let stops = spent(at, now, kept as i64);
    assert(!stops ==> other < at);
}

/// A renewal is tried after a quarter of the claim, and so once more before the holder has to stop.
fn a_holder_can_fail_one_renewal(now: i64, ceiling: u64, apart: u64)
    requires 0 <= now <= 1_000_000_000_000_000, 4 <= ceiling <= 1_000_000_000, apart <= ceiling / 2,
{
    let kept = unused(ceiling, apart);
    let stops = spent(now + ceiling as i64, now + (ceiling / 4) as i64, kept as i64);
    assert(!stops);
}

}
