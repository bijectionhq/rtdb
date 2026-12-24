//! What a caller learns from a finished walk.

use crate::{asked::{Asked, covers}, contract::Law, walk::*};
use vstd::prelude::*;

verus! {

/// A caller that asks about every position gets a word on each position that it gave.
proof fn every_position_has_an_answer<S, E>(goal: Goal, ranges: Seq<(u64, u64)>, history: UncoveredHistory<E>, position: int)
    requires
        divides(goal, ranges, Asked::Every),
        <Walk<E> as Law<Ask<S>, Told<S, E>, Result<UncoveredHistory<E>, Refusal>>>::meets(goal, Ok(history)),
        covers(ranges, position),
    ensures said(goal, history, position),
{
    assert(covers(goal.needed, position));
}

}
