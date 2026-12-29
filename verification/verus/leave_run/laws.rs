//! A database leaves its source after a retry, a refusal or a park that failed.

use crate::{contract::Next, leave_run::*, movement_step::found_at};
use vstd::prelude::*;

verus! {

/// **A retry of a fenced move ends with the fence that stands.** It weighs, parks and fences nothing.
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

/// **The park comes before the fence.** A serving head without objections is parked, and what is fenced is the parked head.
fn a_serving_head_is_fenced_as_it_was_parked<O, H, C, F>(stance: Stance, head: H, parked: H) -> (out: Turn<O, H, C, F>)
    requires free(stance),
    ensures out == ask::<O, H, C, F>(Act::Fence(parked), Stage::Fencing),
{
    let run = LeaveRun { stage: Stage::Weighing { hot: true } };
    let asked: Turn<O, H, C, F> = run.on(Told::Weighed { stance, head });
    match asked {
        Next::Ask(_, run) => run.on(Told::Parked(parked)),
        other => other,
    }
}

/// **No fence without the park.** A park that failed ends the attempt.
fn a_park_that_failed_fences_nothing<O, H, C, F>(why: F) -> (out: Turn<O, H, C, F>)
    ensures stops(out),
{
    let run = LeaveRun { stage: Stage::Parking };
    run.on(Told::Failed(why))
}

/// **A move goes on only from a head of the pool that asks, and only while it has not ended.**
fn a_move_leaves_only_a_head_of_its_pool(ended: bool, left: bool, parked: bool) -> (found: Place)
    ensures found is Hot || found is Parked <==> !ended && !left,
{
    found_at(ended, left, parked)
}

}
