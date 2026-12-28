//! The served log of a node that ended: what has to be known before each step, and what the row still promises.

use crate::{contract::Next, settle_node::*};
use vstd::prelude::*;

verus! {

/// **The log is retired only over claims that are settled.** After any true answer, a request to retire it rests on a log that
/// takes no more records, on a settlement of every claim, or on an operator's statement.
fn no_retirement_over_an_open_claim(run: SettleNode, Ghost(act): Ghost<Act>, told: Told) -> (out: Turn)
    requires run.asks(act), answered(act, told),
    ensures out matches Next::Ask(Act::Retire, _) ==> may_retire(),
{
    run.on(told)
}

/// **The row goes last.** It is deleted only when the log is retired, and the log was one that may be.
fn the_row_goes_last(run: SettleNode, Ghost(act): Ghost<Act>, told: Told) -> (out: Turn)
    requires run.asks(act), answered(act, told),
    ensures out matches Next::Ask(Act::Forget, _) ==> may_retire() && released(),
{
    run.on(told)
}

/// **A missing log isn't an ended one.** Its birth can still be on its way, so it is made impossible first.
fn an_unborn_log_is_spent_before_the_row_goes(given_up: bool) -> (out: Turn)
    ensures out matches Next::Ask(Act::Spend, _),
{
    let run = SettleNode { act: Act::Look, given_up };
    run.on(Told::Unborn)
}

/// **An unknown answer is never "done".** Every step that nobody can vouch for leaves the row, also for a log that was given up.
fn an_unknown_answer_leaves_the_row(act: Act, given_up: bool) -> (out: Turn)
    ensures out == stays(Stays::NotDone),
{
    let run = SettleNode { act, given_up };
    run.on(Told::Not)
}

/// Without an operator's statement an open claim leaves the served log as it is.
fn an_open_claim_leaves_the_log_open() -> (out: Turn)
    ensures out == stays(Stays::Waiting),
{
    let run = SettleNode { act: Act::Settle, given_up: false };
    run.on(Told::Waiting)
}

/// **A repeat gives the same end.** A process that finds the log closed, or its id spent, retires it again and deletes the row.
fn a_repeat_after_a_crash_ends_the_same(born: bool) -> (out: Turn)
    ensures out == Next::<Act, SettleNode, Result<(), Stays>>::Done(Ok(())),
{
    let first = match begin(false) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) };
    let ended = if born {
        first
    } else {
        match first.on(Told::Unborn) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) }
    };
    let retired = match ended.on(Told::Closed) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) };
    let last = match retired.on(Told::Released) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) };
    last.on(Told::Forgotten)
}

/// What a journal with a spent id says, whatever its state: nothing in it can be open.
fn a_spent_journal_has_no_open_claim(journal: Journal) -> (out: Option<Told>)
    ensures out != Some(Told::Open),
{
    looked(journal, true)
}

}
