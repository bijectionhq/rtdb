//! What a run of a Publish can't do, and what its caller may conclude.

use crate::{contract::Law, publish_run::*};
use vstd::prelude::*;

verus! {

/// A run that was dropped after its decision was applied leaves an earlier decision to the next one. So however many runs
/// were dropped, none of them sends a second decision.
proof fn a_decision_is_sent_only_where_none_stands<T, R, D, E>(run: PublishRun<T, R>, decision: D)
    requires <PublishRun<T, R> as Law<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>>>::awaits(&run, Ask::Decide(decision)),
    ensures !earlier(), admitted(decision),
{
}

/// A caller that hears of a refused decision may send the publication anew.
proof fn a_definite_refusal_excludes_every_send<T, R, D, E>(why: E)
    requires
        <PublishRun<T, R> as Law<Ask<T, D>, Told<R, D, E>, Result<R, Refusal<E>>>>::meets((), Err(Refusal::TurnedDown(why))),
    ensures !earlier(), !applied(),
{
}

}
