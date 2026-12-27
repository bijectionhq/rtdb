//! Reapplying allocation bounds and observing an erase across successive reads.

use crate::database_w47_step::{Progress, capped, pending};
use vstd::prelude::*;

verus! {

proof fn tighter_budget_wins_in_either_order(bytes: usize, tighter: usize, engine: usize)
    requires 0 < tighter <= engine,
    ensures
        capped(capped(bytes, tighter), engine) == capped(bytes, tighter),
        capped(capped(bytes, engine), tighter) == capped(bytes, tighter),
{
}

proof fn only_purge_ends_pending_work(next: Progress)
    ensures
        pending::<()>(Ok(Progress::Pending)) == pending::<()>(Ok(Progress::Unproven)),
        (pending::<()>(Ok(next)) == Ok(false)) <==> (next is Purged),
{
}

proof fn failed_observation_preserves_the_error<E>(error: E)
    ensures pending(Err(error)) == Err(error),
{
}

}
