//! Settlement across successive observations of a writer or an ended node.

use vstd::prelude::*;

verus! {

/// Accumulating more evidence cannot undo an observed reason to withdraw.
proof fn withdrawal_stands(missing: bool, denied: bool, conflict: bool, later: (bool, bool, bool))
    requires !can_retry(missing, denied, conflict),
    ensures !can_retry(missing || later.0, denied || later.1, conflict || later.2),
{
}

/// A lost reading cannot unblock a refusal that still applies to the observed decision.
proof fn unread_decision_keeps_the_block(held: i64, prior: Option<bool>, turn: i64, decision: bool)
    requires barred(held, prior, turn, Some(decision)),
    ensures barred(held, prior, turn, None),
{
}

/// An unfinished plan reports the first transient miss unless a permanent refusal intervenes.
proof fn two_refusals<S, E>(stays: S, first: E, next: E, blocked: bool)
    ensures ({
        let prior = remembered(None, first, false);
        reported(Err(stays), remembered(prior, next, blocked)) == Err(if blocked { next } else { first })
    }),
{
}

/// An earlier miss cannot overturn a plan that finished after a permitted give-up.
proof fn completed_after_miss<S, E>(end: Result<(), S>, prior: Option<E>, miss: E)
    requires end is Ok,
    ensures reported(end, remembered(prior, miss, false)) == Ok(Ok(())),
{
}

}
