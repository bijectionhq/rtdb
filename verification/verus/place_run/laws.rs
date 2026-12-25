//! Where one Drop ends its database. That a late or repeated End changes nothing is a law of `end_run`, which sends each of them.

use crate::{contract::Next, place_run::*, succession::EndRoute};
use vstd::prelude::*;

verus! {

/// Something is in a list if it is the last one or among the others.
proof fn the_last_one_or_another(batches: Seq<u64>, holds: u64)
    ensures batches.len() > 0 ==> (batches.contains(holds) <==> batches.last() == holds || batches.drop_last().contains(holds)),
{
    if batches.len() > 0 {
        let others = batches.drop_last();
        if batches.contains(holds) && batches.last() != holds {
            let at = choose|at: int| 0 <= at < batches.len() && batches[at] == holds;
            assert(others[at] == holds);
        }
        if others.contains(holds) {
            let at = choose|at: int| 0 <= at < others.len() && others[at] == holds;
            assert(batches[at] == holds);
        }
        if batches.last() == holds { assert(batches[batches.len() - 1] == holds); }
    }
}

/// The batch that the quorum holds is the one that is tried now or one that is left, if anybody told it.
spec fn looks_for(turn: Turn<(), u64, u64, ()>, told: Seq<u64>, holds: u64) -> bool {
    match turn {
        Next::Ask(Act::End(At::Disputed(Some(batch))), run) => {
            &&& run.stage matches Stage::Guessing { left } && (told.contains(holds) <==> batch == holds || left@.contains(holds))
        },
        Next::Done(Err(Unfinished::NoQuorum)) => !told.contains(holds),
        _ => false,
    }
}

spec fn guesses_left(turn: Turn<(), u64, u64, ()>) -> nat {
    match turn {
        Next::Ask(_, run) => run.rest().1 + 1,
        Next::Done(_) => 0,
    }
}

/// **A disputed database ends at the batch that a quorum holds, and nowhere else.** The keepers and the incident told some
/// batches, and the head refuses each one that no quorum holds. If the right one is among them, the Drop ends there. If not, it
/// ends nothing and can come again.
fn a_disputed_drop_ends_where_the_quorum_stands(told: Vec<u64>, holds: u64) -> (out: Option<u64>)
    ensures out == if told@.contains(holds) { Some(holds) } else { None::<u64> },
{
    let ghost all = told@;
    let run: PlaceRun<u64> = PlaceRun { route: EndRoute::Disputed, stage: Stage::Disputing };
    let mut turn: Turn<(), u64, u64, ()> = run.on(Told::Guesses(told));
    proof { the_last_one_or_another(all, holds); }
    loop
        invariant looks_for(turn, all, holds),
        decreases guesses_left(turn),
    {
        match turn {
            Next::Ask(Act::End(At::Disputed(Some(batch))), run) => {
                if batch == holds {
                    let landed: Turn<(), u64, u64, ()> = run.on(Told::Ended(batch));
                    return match landed {
                        Next::Done(Ok(at)) => Some(at),
                        _ => None,
                    };
                }
                let ghost stage = run.stage;
                let ghost left = match stage { Stage::Guessing { left } => left@, _ => Seq::<u64>::empty() };
                turn = run.on(Told::NotLast);
                proof { the_last_one_or_another(left, holds); }
            }
            _ => return None,
        }
    }
}

/// **After an End without an answer no other place is tried.** It can have landed, and the next one would name another place.
fn an_end_without_an_answer_is_the_last_one<H, B, O, F>(route: EndRoute, left: Vec<B>, guessing: bool, why: F) -> (out: Turn<H, B, O, F>)
    ensures out == fails::<H, B, O, F>(Unfinished::Failed(why)),
{
    let run = PlaceRun { route, stage: if guessing { Stage::Guessing { left } } else { Stage::Ending } };
    run.on(Told::Failed(why))
}

/// **An order that came before the last commit ends nothing.** A legal hold can be in that commit, and nobody looked at it.
fn a_late_order_ends_nothing<H, B, O, F>(tail: Option<B>) -> (out: Turn<H, B, O, F>)
    ensures out == fails::<H, B, O, F>(Unfinished::Late),
{
    let run = PlaceRun { route: EndRoute::LastHot, stage: Stage::Fencing };
    run.on(Told::Fenced { tail, late: true })
}

/// **A head that a writer can park is not ended from here.** The run asks for no act.
fn a_head_that_can_be_parked_is_left_alone<H, B, O, F>(held: bool) -> (out: Turn<H, B, O, F>)
    ensures out == fails::<H, B, O, F>(Unfinished::NotParked),
{
    begin(EndRoute::Refused, held)
}

}
