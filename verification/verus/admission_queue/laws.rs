// What a waiter can rely on.

use vstd::prelude::*;

use crate::admission_step::{activation_limit, decide, Activation, Budgets, Decision};
use crate::queue_step::*;

verus! {

/// ADMISSION-QUEUE-1: with each turn that begins, every database that was not first comes one place nearer to its own. So a
/// database that stands at place `n` has its turn after `n` turns of others.
fn each_turn_brings_the_others_nearer(queue: &mut Queue)
    requires old(queue).is_sound(), old(queue).granted is None, old(queue).waiting@.len() > 0,
    ensures
        final(queue).granted is Some,
        forall|p: int| 0 < p < old(queue).turns@.len() ==> final(queue).turns@[p - 1] == #[trigger] old(queue).turns@[p],
{
    let ghost before = queue.turns@;
    let _ = queue.end();
    proof {
        assert(queue.turns@ == turned(before));
        assert forall|p: int| 0 < p < before.len() implies queue.turns@[p - 1] == #[trigger] before[p] by {
            assert(before.remove(0)[p - 1] == before[p]);
        }
    }
}

/// ADMISSION-QUEUE-2: a newcomer moves nobody back, neither among the databases nor among the waiters.
fn a_newcomer_moves_nobody_back(queue: &mut Queue, database: u128)
    requires old(queue).is_sound(),
    ensures
        forall|p: int| 0 <= p < old(queue).turns@.len() ==> final(queue).turns@[p] == #[trigger] old(queue).turns@[p],
        forall|p: int| 0 <= p < old(queue).waiting@.len() ==> final(queue).waiting@[p] == #[trigger] old(queue).waiting@[p],
{
    let _ = queue.join(database);
}

/// ADMISSION-QUEUE-3: the turn of a waiter that leaves does not stay with it. Somebody else has it, or nobody waits.
fn no_turn_stays_with_one_that_left(queue: &mut Queue, id: u64)
    requires old(queue).is_sound(), old(queue).granted == Some(id),
    ensures
        final(queue).granted is None <==> final(queue).waiting@.len() == 0,
        final(queue).granted matches Some(next) ==> has(final(queue).waiting@, next),
{
    let _ = queue.leave(id);
}

/// ADMISSION-QUEUE-4: what the budgets admit never holds more slots than the node has.
fn no_more_slots_than_there_are(queue: &mut Queue, activation: Activation, budgets: Budgets, mine: Option<u64>)
    requires
        old(queue).is_sound(),
        budgets.activations == old(queue).held,
        old(queue).held <= activation_limit(budgets),
    ensures final(queue).held <= activation_limit(budgets),
{
    if let Decision::Admit = decide(activation, &budgets) {
        let _ = queue.admit(mine);
    }
}

/// ADMISSION-QUEUE-5: a waiter that a pace stops holds nobody up for longer than the turns that are owed. With none owed, a
/// request without a place in the queue is asked at once.
fn a_paced_waiter_holds_nobody_up(queue: &mut Queue, id: u64) -> (asked: bool)
    requires old(queue).is_sound(), old(queue).granted == Some(id), old(queue).owed == 0,
    ensures asked,
{
    let _ = queue.pass(id);
    !queue.is_anothers_turn(None)
}

}
