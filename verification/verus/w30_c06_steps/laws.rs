//! Composition laws for the decisions that the production callers use.

use crate::transition_w30_step::{self as transition, HoldState};
use vstd::prelude::*;

verus! {

/// The observation that ends a hold closes it for each later one, whatever clock that one reads.
proof fn a_hold_ends_once(expired: bool, bounded: bool, held: bool, later: bool)
    requires transition::hold(true, expired, bounded, held) is JustExpired,
    ensures !expired, transition::hold(true, true, bounded, later) is Closed,
{
}

/// A seal that grants a fork can be read up to its own position.
fn a_fork_can_read_its_seal(state: HoldState, seal: u64) {
    let forkable = transition::is_forkable(state);
    let read = transition::admits_read(state, seal, seal);
    let ended = transition::ends_hold(state);
    assert(forkable ==> read && !ended);
}

/// An order that holds a birth is never told that its slot is unused.
fn a_birth_is_never_replayed_as_unused(retired: bool, live: bool, fresh: bool) {
    let slot = transition::replay_slot(retired, live, true, fresh);
    assert(!(slot is Vacant));
}

/// A writer has one successor.
fn an_epoch_has_one_successor(epoch: u64, one: u64, other: u64) {
    let first = transition::succeeds(true, epoch, one);
    let second = transition::succeeds(true, epoch, other);
    assert(first && second ==> one == other);
}

/// A closure of a slot that nothing used, and that expired, keeps its target only if its order had a key.
fn an_unadmitted_fork_has_no_birth(born: bool, expired: bool, vacant: bool, keyed: bool) {
    let unadmitted = transition::is_unadmitted(born, expired);
    let stands = transition::vacancy_stands(vacant, born, keyed);
    assert(unadmitted && stands ==> (vacant <==> keyed));
}

} // verus!
