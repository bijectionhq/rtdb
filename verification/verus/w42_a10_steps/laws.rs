//! Settlement across successive observations of a writer or an ended node.

use vstd::prelude::*;

verus! {

/// A lost reading cannot unblock a refusal that still applies to the observed decision.
fn unread_decision_keeps_the_block(held: i64, prior: Option<bool>, turn: i64, decision: bool) {
    let known = crate::ended_nodes_step::remains_blocked(held, prior, turn, Some(decision));
    let unread = crate::ended_nodes_step::remains_blocked(held, prior, turn, None);
    assert(known ==> unread);
}

/// An unfinished plan reports the first transient miss unless a permanent refusal intervenes.
fn two_refusals<S, E>(stays: S, first: E, next: E, blocked: bool) {
    let prior = crate::ended_nodes_step::remember(None, first, false);
    let failure = crate::ended_nodes_step::remember(Some(prior), next, blocked);
    let result = crate::ended_nodes_step::settled(Err(stays), Some(failure));
    assert(result == Err(if blocked { next } else { first }));
}

/// An earlier miss cannot overturn a plan that finished after a permitted give-up.
fn completed_after_miss<S, E>(end: Result<(), S>, prior: Option<E>, miss: E)
    requires end is Ok,
{
    proof { assert(end == Ok::<(), S>(end->Ok_0)); assert(end->Ok_0 == ()); assert(end == Ok::<(), S>(())); }
    let failure = crate::ended_nodes_step::remember(prior, miss, false);
    let result = crate::ended_nodes_step::settled(end, Some(failure));
    assert(result == Ok::<Result<(), S>, E>(Ok(())));
}

}
