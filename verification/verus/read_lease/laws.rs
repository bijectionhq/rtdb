//! What a reader may conclude when a file that its catalog references is not found.

use super::verdict::admits;
use vstd::prelude::*;

verus! {

/// READ-LEASE-1: once a file was deleted, no earlier than the lease ended, the lease no longer runs, so its absence is never
/// reported as a loss.
fn a_permitted_deletion_is_no_loss(deadline: u64, deleted: u64, now: u64)
    requires deadline <= deleted <= now,
{
    let left = if now < deadline { (deadline - now) as u128 } else { 0 };
    let running = admits(left);
    assert(!running);
}

/// READ-LEASE-2: before the deadline the lease runs, so an absent file is reported as lost and not as a late read.
fn an_absence_under_the_lease_is_a_loss(deadline: u64, now: u64)
    requires now < deadline,
{
    let running = admits((deadline - now) as u128);
    assert(running);
}

}
