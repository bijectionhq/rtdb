//! What any number of steps can make of a standing. The laws run the shipped judgement on every step.

use vstd::prelude::*;

use crate::lawful_step::{Act, Place, Stand, annex_keeps, may_follow, retires};

verus! {

/// An act that may make a held or quarantined database active.
pub open spec fn frees(act: Act) -> bool { act is CompleteResume || act is Restore || act is ClearQuarantine }

// LAW STANDING-STEP-1. However many steps follow, a database that is not active stays so until a Resume completes, a Restore ends the
// suspension or a clearance ends the quarantine. It answers whether every step was admitted.
pub fn only_three_acts_free_a_database(from: Stand, steps: &Vec<(Act, Stand)>) -> (out: bool)
    requires
        !from.active(),
        forall|i: int| 0 <= i < steps@.len() ==> !frees((#[trigger] steps@[i]).0),
    ensures out ==> forall|i: int| 0 <= i < steps@.len() ==> !(#[trigger] steps@[i]).1.active(),
{
    let mut stand = from;
    let mut at: usize = 0;
    while at < steps.len()
        invariant
            at <= steps@.len(),
            !stand.active(),
            forall|i: int| 0 <= i < steps@.len() ==> !frees((#[trigger] steps@[i]).0),
            forall|i: int| 0 <= i < at ==> !(#[trigger] steps@[i]).1.active(),
        decreases steps@.len() - at,
    {
        let (act, next) = steps[at];
        assert(!frees(steps@[at as int].0));
        if !may_follow(stand, act, next) { return false; }
        stand = next;
        at += 1;
    }
    true
}

// LAW STANDING-STEP-2. Nothing follows an end, neither a step nor an edit of the annex.
pub fn an_end_is_final(from: Stand, act: Act, to: Stand, one_suspension: bool) -> (out: (bool, bool))
    requires from.place is Ended,
    ensures out == (false, false),
{
    (may_follow(from, act, to), annex_keeps(from, to, one_suspension))
}

// LAW STANDING-STEP-3. A clearance ends the quarantine alone: a suspended database stays suspended under it.
pub fn a_clearance_ends_no_suspension(from: Stand, to: Stand) -> (out: bool)
    requires from.place is Suspended,
    ensures out ==> to.place is Suspended,
{
    may_follow(from, Act::ClearQuarantine, to)
}

// LAW STANDING-STEP-4. A birth that was published stays published, whatever step or edit of the annex follows. And no step
// publishes one: only an edit does, which its publisher sends.
pub fn a_published_birth_stays_published(from: Stand, act: Act, to: Stand, one: bool) -> (out: (bool, bool))
    ensures
        out.0 && !(act is End) ==> to.unbound == from.unbound,
        out.1 && !from.unbound ==> !to.unbound,
{
    (may_follow(from, act, to), annex_keeps(from, to, one))
}

/// A move is refused for good over the fence of that very move, or under a quarantine. The fence of another move is no reason,
/// and neither is a healthy head without one.
fn a_move_is_retired_over_its_own_fence_alone(named: u128, other: u128, quarantined: bool)
    requires other != named,
{
    let over_another = retires(quarantined, named, Some(other));
    assert(!over_another);
    let healthy = retires(false, named, None);
    assert(!healthy);
}

}
