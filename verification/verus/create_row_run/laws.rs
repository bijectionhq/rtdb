//! Orders of events in which two callers create one row, or a create has no answer.

use crate::{contract::{Law, Next}, create_row_run::*};
use vstd::prelude::*;

verus! {

/// A lost comparison followed by an empty read distinguishes a vanished winner from an uncertain write.
fn the_winner_vanished_before_readback<W, T, R, F>() -> (out: Turn<W, T, R, F>)
    ensures out == ended::<W, T, R, F>(Err(Unfinished::Vanished)),
{
    let run = CreateRowRun { stage: Stage::Creating };
    let asked: Turn<W, T, R, F> = run.on(Told::Occupied);
    match asked {
        Next::Ask(Act::Read, run) => run.on(Told::Missing),
        other => other,
    }
}

/// **A create without an answer is never told as nothing nor as another caller's row**, unless the reading after it shows so.
fn an_unknown_create_stays_unknown<W, T, R, F>(write: W) -> (out: Turn<W, T, R, F>)
    ensures out == ended::<W, T, R, F>(Err(Unfinished::Unsettled)),
{
    let run = CreateRowRun { stage: Stage::Creating };
    let asked: Turn<W, T, R, F> = run.on(Told::Unknown(write));
    match asked {
        Next::Ask(_, run) => run.on(Told::Unsettled),
        other => other,
    }
}

/// A lost acknowledgment followed by a conclusive readback returns the exact winning tag or row.
fn settlement_returns_the_winner<W, T, R, F>(write: W, winner: Created<T, R>) -> (out: Turn<W, T, R, F>)
    ensures out == ended::<W, T, R, F>(Ok(winner)),
{
    let run = CreateRowRun { stage: Stage::Creating };
    let asked: Turn<W, T, R, F> = run.on(Told::Unknown(write));
    match asked {
        Next::Ask(Act::Settle(_), run) => match winner {
            Created::Mine(tag) => run.on(Told::Created(tag)),
            Created::Theirs(existing) => run.on(Told::Found(existing)),
        },
        other => other,
    }
}

/// **The second of two callers gets the row of the first.**
fn the_second_caller_gets_the_first_row<W, T, R, F>(row: R) -> (out: Turn<W, T, R, F>)
    ensures out == ended::<W, T, R, F>(Ok(Created::Theirs(row))),
{
    let run = CreateRowRun { stage: Stage::Creating };
    let asked: Turn<W, T, R, F> = run.on(Told::Occupied);
    match asked {
        Next::Ask(_, run) => run.on(Told::Found(row)),
        other => other,
    }
}

/// **Whoever is told of another caller's row wrote none, and never will.**
proof fn another_row_means_that_none_was_written<W, T, R, F>(row: R)
    requires <CreateRowRun as Law<Act<W>, Told<W, T, R, F>, End<T, R, F>>>::meets((), Ok(Created::Theirs(row))),
    ensures refused(),
{
}

}
