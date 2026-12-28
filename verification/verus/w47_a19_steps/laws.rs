//! Reapplying allocation bounds and observing an erase across successive reads.

use crate::database_w47_step::{capped, erase_pending};
use vstd::prelude::*;

verus! {

proof fn tighter_budget_wins_in_either_order(bytes: usize, tighter: usize, engine: usize)
    requires tighter <= engine,
    ensures
        capped(capped(bytes, tighter), engine) == capped(bytes, tighter),
        capped(capped(bytes, engine), tighter) == capped(bytes, tighter),
{
}

/// A known erase stops being pending on the first checkpoint that reaches its position.
fn checkpoint_progress(position: u64, floor: u64, later: u64) -> (out: (Option<bool>, Option<bool>))
    requires floor <= later,
    ensures
        (out.0 == Some(true) && out.1 == Some(false)) <==> (floor < position <= later),
        out.0 == Some(false) ==> out.1 == Some(false),
        out.0 == Some(floor < position),
        out.1 == Some(later < position),
{
    let before = erase_pending(Some(position), floor);
    let after = erase_pending(Some(position), later);
    (before, after)
}

}
