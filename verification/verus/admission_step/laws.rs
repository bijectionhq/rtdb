use vstd::prelude::*;

use crate::admission_step::{decide, full, refused_wake, roomy, turn, Activation, Budgets, Decision, ResidencyOverload, Short, Turn};

verus! {

/// After a zone loss the recoveries wait for the node's activations, and the wakes beside them are sent on.
pub fn a_recovery_waits_where_a_wake_is_refused(budgets: &Budgets)
    requires
        roomy(*budgets),
        full(*budgets),
        budgets.queued < budgets.max_queued,
{
    let recovery = decide(Activation::Failover, budgets);
    assert(recovery == Decision::Queue(Short::Activations));
    let wake = decide(Activation::Wake, budgets);
    assert(wake == Decision::Refuse(ResidencyOverload::WakesInFlight));
}

/// What a wake gets, a recovery gets as well.
pub fn a_wake_is_never_put_before_a_recovery(budgets: &Budgets) {
    let wake = decide(Activation::Wake, budgets);
    let recovery = decide(Activation::Failover, budgets);
    assert(wake is Admit ==> recovery is Admit);
}

/// The slots that databases hold stay within the node's limit over every admitted wake.
pub fn an_admitted_wake_keeps_the_slots_within_the_limit(
    occupied: bool, held: usize, max_held: usize, waking: usize, max_waking: usize,
)
    requires held <= max_held, waking <= max_waking,
{
    let refused = refused_wake(occupied, held, max_held, waking, max_waking);
    if refused.is_none() {
        assert(held + (if occupied { 0int } else { 1int }) <= max_held);
        assert(waking + 1 <= max_waking);
    }
}

/// While a slot is kept for a waiter, no other request reaches the budgets that would admit it.
pub fn a_newcomer_never_passes_the_waiter_whose_turn_it_is(waiting: bool, queued: usize, max_queued: usize) {
    let next = turn(true, waiting, queued, max_queued);
    assert(!(next is Decide));
}

/// A queue within its bound stays there when a request joins it.
pub fn the_queue_stays_within_its_bound(held_for_another: bool, waiting: bool, queued: usize, max_queued: usize)
    requires queued <= max_queued,
{
    let next = turn(held_for_another, waiting, queued, max_queued);
    assert(next is Join ==> queued + 1 <= max_queued);
}

}
