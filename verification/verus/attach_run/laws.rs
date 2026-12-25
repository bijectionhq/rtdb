//! An attach whose fork ends under it, whose move or mark fails, or that another run finishes first.

use crate::{attach_run::*, contract::Next};
use vstd::prelude::*;

verus! {

/// **Nothing is moved or published before the attach was read again.** The first act after the reservation is that read, and
/// after a reservation that failed too, because part of it can stand.
fn a_reservation_is_followed_by_a_second_look<D, P, T, O, F>(told: Told<D, P, T, O, F>) -> (out: Turn<D, P, T, O, F>)
    requires told is Reserved || told is Failed,
    ensures out matches Next::Ask(Act::Recheck, _),
{
    let run = AttachRun { stage: Stage::Reserving };
    run.on(told)
}

/// **An attach whose fork ended leaves nothing reserved.** The caller hears of the end only after the release.
fn an_ended_fork_keeps_no_reservation<D, P, T, O, F>(held: Held<D, F>) -> (out: Turn<D, P, T, O, F>)
    ensures out == ends::<D, P, T, O, F>(Err(Unattached::Ended)),
{
    let run = AttachRun { stage: Stage::Rechecking(held) };
    let next: Turn<D, P, T, O, F> = run.on(Told::Over);
    match next {
        Next::Ask(Act::Release, run) => run.on(Told::Released),
        other => other,
    }
}

/// **A move that another run finished counts as done.** This one goes on with the publication, which repeats without effect.
fn a_move_that_another_run_finished_is_no_failure<D, P, T, O, F>(asked: D, why: F, at: D) -> (out: Turn<D, P, T, O, F>)
    ensures out == ask::<D, P, T, O, F>(Act::Publish(at), Stage::Publishing { moves: true }),
{
    let run = AttachRun { stage: Stage::Carrying };
    let next: Turn<D, P, T, O, F> = run.on(Told::NotCarried { at: asked, why });
    match next {
        Next::Ask(_, run) => run.on(Told::Routed(at)),
        other => other,
    }
}

/// **A fork from another pool is marked before its attach is recorded as ended.** The record ends the authority of the mark.
fn the_source_is_marked_first<D, P, T, O, F>(fork: P) -> (out: Turn<D, P, T, O, F>)
    ensures out == ask::<D, P, T, O, F>(Act::Mark(fork), Stage::Marking),
{
    let run = AttachRun { stage: Stage::Publishing { moves: true } };
    run.on(Told::Published(fork))
}

/// **A mark that failed is taken as done only where the end of the attach stands.** Otherwise the caller hears why it failed.
fn a_failed_mark_is_told<D, P, T, O, F>(asked: P, why: F) -> (out: Turn<D, P, T, O, F>)
    ensures out == ends::<D, P, T, O, F>(Err(Unattached::Failed(why))),
{
    let run = AttachRun { stage: Stage::Marking };
    let next: Turn<D, P, T, O, F> = run.on(Told::NotMarked { fork: asked, why });
    match next {
        Next::Ask(_, run) => run.on(Told::Open),
        other => other,
    }
}

}
