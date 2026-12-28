//! A database leaves its source after a retry, a refusal or a settlement that failed.

use crate::{contract::Next, leave_run::*};
use vstd::prelude::*;

verus! {

/// **A retry of a fenced move ends with the fence that stands.** It weighs, settles and fences nothing.
fn a_retry_finds_its_own_fence<O, H, C, F>(cut: C) -> (out: Turn<O, H, C, F>)
    ensures out == ends::<O, H, C, F>(Ok(cut)),
{
    let first: Turn<O, H, C, F> = begin();
    match first {
        Next::Ask(_, run) => run.on(Told::Selected(cut)),
        other => other,
    }
}

/// **A retired move is never fenced.** Its route can be with the source again already. A quarantined head is refused too, so no
/// fence hides the mark.
fn a_retired_move_is_never_fenced<O, H, C, F>(hot: bool, stance: Stance, head: H) -> (out: Turn<O, H, C, F>)
    requires stance.retired || stance.quarantined,
    ensures stops(out),
{
    let run = LeaveRun { stage: Stage::Weighing { hot } };
    run.on(Told::Weighed { stance, head })
}

/// **The settlement comes before the fence.** The first act on a parked head without objections settles what its writer left.
fn a_parked_head_is_settled_first<O, H, C, F>(stance: Stance, head: H) -> (out: Turn<O, H, C, F>)
    requires free(stance),
    ensures out == ask::<O, H, C, F>(Act::Settle(head), Stage::Settling),
{
    let run = LeaveRun { stage: Stage::Weighing { hot: false } };
    run.on(Told::Weighed { stance, head })
}

/// **No fence without the settlement.** A settlement that failed ends the attempt, and the head stays parked.
fn a_settlement_that_failed_fences_nothing<O, H, C, F>(why: F) -> (out: Turn<O, H, C, F>)
    ensures stops(out),
{
    let run = LeaveRun { stage: Stage::Settling };
    run.on(Told::Failed(why))
}

}
