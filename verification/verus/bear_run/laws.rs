//! An attempt whose parent, record, image or head refuses it, and one that cannot say whether its head stands.

use crate::{bear_run::*, contract::Next};
use vstd::prelude::*;

verus! {

/// **A prepared fork judges its parent behind its open edge.** So a list of the parent's forks that misses the edge read a
/// parent that this judgment refuses.
fn the_parent_is_judged_behind_the_edge<E, I, H, F>(edge: E) -> (out: Turn<E, I, H, F>)
    ensures out == ask::<E, I, H, F>(Act::Judge(edge), Stage::Judging),
{
    let run = BearRun { stage: Stage::Opening { prepares: true } };
    run.on(Told::Opened(edge))
}

/// **The record takes the id before anything of the fork is in storage.**
fn the_id_is_taken_before_the_image<E, I, H, F>(edge: E) -> (out: Turn<E, I, H, F>)
    ensures out == ask::<E, I, H, F>(Act::Record(edge), Stage::Recording),
{
    let run = BearRun { stage: Stage::Judging };
    run.on(Told::Admitted(edge))
}

/// **An attempt that is refused behind its edge gives itself up.** The caller hears why it was refused.
fn a_refused_attempt_gives_up<E, I, H, F>(stage: Stage<H, F>, edge: E, why: F) -> (out: Turn<E, I, H, F>)
    requires stage is Judging || stage is Recording || stage is Writing || stage is Founding,
    ensures out == ends::<E, I, H, F>(Err(Unborn::Failed(why))),
{
    let run = BearRun { stage };
    let next: Turn<E, I, H, F> = run.on(Told::Refused { edge, why });
    match next {
        Next::Ask(Act::GiveUp(_), run) => run.on(Told::GivenUp),
        other => other,
    }
}

/// **An attempt that cannot say whether its head stands leaves the edge open.** Its timer reads what became of the birth.
/// A driver that tells such an attempt as refused keeps the edge as well, because to give up closes none of an unsettled birth.
fn an_unread_head_keeps_its_edge<E, I, H, F>(prepares: bool, why: F) -> (out: Turn<E, I, H, F>)
    ensures out is Done,
{
    let run = BearRun { stage: Stage::Founding { prepares } };
    run.on(Told::Failed(why))
}

/// **The edge of a head that stands is settled before the caller hears of the birth.**
fn a_born_head_settles_its_edge<E, I, H, F>(prepares: bool, edge: E, head: H) -> (out: Turn<E, I, H, F>)
    ensures out == ask::<E, I, H, F>(Act::Settle(edge), Stage::Settling(head)),
{
    let run = BearRun { stage: Stage::Founding { prepares } };
    run.on(Told::Founded(edge, head))
}

}
