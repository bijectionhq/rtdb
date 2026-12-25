//! A pool move at the desk after a lost answer, a refusal or another finisher.

use crate::{contract::Next, move_order::*};
use vstd::prelude::*;

verus! {

/// **A move whose adoption was not answered is kept.** The adoption can have landed, so a desk that asks the source only after
/// an exclusion ends here without a refusal, and the next attempt finds what came of it.
fn an_adoption_without_an_answer_is_not_refused<R, F>(cut: u64, why: F) -> (out: CarryTurn<R, F>)
    ensures out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Done(Err(Unfinished::Failed(why))),
{
    let first: CarryTurn<R, F> = carry(Judge::Excluded);
    match first {
        Next::Ask(_, run) => {
            let adopts: CarryTurn<R, F> = run.on(CarryTold::Fenced(cut));
            match adopts {
                Next::Ask(_, run) => run.on(CarryTold::Failed(why)),
                other => other,
            }
        }
        other => other,
    }
}

/// **An adoption at another cut is no adoption.** The balancer puts it to the source, and hears of no moved database.
fn an_adoption_at_another_cut_is_put_to_the_source<R, F>(cut: u64, at: u64) -> (out: CarryTurn<R, F>)
    requires at != cut,
    ensures out == Next::<CarryAct, CarryRun<F>, CarryEnd<R, F>>::Ask(
        CarryAct::Refuse, CarryRun { judge: Judge::Always, stage: CarryStage::Refusing(Unfinished::OtherCut) }),
{
    let run: CarryRun<F> = CarryRun { judge: Judge::Always, stage: CarryStage::Adopting(cut) };
    run.on(CarryTold::Adopted(at))
}

/// **A mark without an answer is read for.** If another finisher released the route the move is over, and otherwise the caller
/// hears why the mark failed and the route stays held.
fn a_mark_without_an_answer_is_read_for<S, F>(why: F, held: bool) -> (out: RouteTurn<S, F>)
    ensures out == Next::<RouteAct<S>, RouteRun<F>, Result<(), RouteUnfinished<F>>>::Done(
        if held { Err(RouteUnfinished::Failed(why)) } else { Ok(()) }),
{
    let run = RouteRun { stage: RouteStage::Marking };
    let asked: RouteTurn<S, F> = run.on(RouteTold::Failed(why));
    let out = match asked {
        Next::Ask(_, run) => if held { run.on(RouteTold::Held) } else { run.on(RouteTold::Over) },
        other => other,
    };
    proof {
        let g_out = out;
        if !held {
            match g_out {
                Next::Done(res) => {
                    assert(res is Ok);
                    let u: () = res->Ok_0;
                    assert(u == ());
                }
                _ => {}
            }
        }
    }
    out
}

}
