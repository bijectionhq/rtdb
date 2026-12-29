//! One node that is gone, busy or confused does not speak for its pool. A refusal for good does.

use super::outcome::{Fate, Outcome, Standing, Turn};
use super::repeat_ask::{ActHeard, AskNext, Heard, act_fate, genesis_delay, next_ask, pool_refusal};
use vstd::prelude::*;

verus! {

/// ASK-1: a node that gave no answer never ends the request.
fn a_silent_node_ends_nothing() {
    let next = next_ask(Heard::Nothing);
    assert(next is Another);
}

/// ASK-2: a refusal for good is not asked again of the next node.
fn a_refusal_for_good_ends_the_request(never: bool, node_only: bool, advice: Option<u64>) {
    let for_good = pool_refusal(never, node_only);
    let next = next_ask(Heard::Refused { for_good });
    let delay = genesis_delay(never, node_only, advice, 2u64);
    assert(next is End <==> never && !node_only);
    assert(next is Another <==> delay is Some);
}

/// ASK-3: once a node may have begun the act, no later answer of another node ends the call as if nothing was done.
fn a_begun_act_stays_in_doubt(of_one_node: bool, reason: Fate, later: ActHeard, error: u64) {
    let first = Outcome::<(), u64>::undecided(act_fate(ActHeard::Refused { of_one_node, may_stand: true, reason }), error);
    let standing = Standing::Clean.after(&first);
    let second = Outcome::<(), u64>::undecided(act_fate(later), error);
    let end = standing.after(&second);
    assert(end is InDoubt);
}

/// ASK-4: a node that failed behind its seal does not end the call, because the next one finishes the same act.
fn the_next_node_finishes_what_stands() {
    let turn = act_fate(ActHeard::Refused { of_one_node: false, may_stand: true, reason: Fate::Transient }).turn();
    assert(turn is SameKey);
}

}
