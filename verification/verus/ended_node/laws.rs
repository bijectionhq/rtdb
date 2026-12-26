//! The own logs of a node that ended: what has to be known before each step, and what the row still promises.

use crate::{contract::Next, covered_end::*, settle_node::*};
use vstd::prelude::*;

verus! {

/// **The served log ends only over claims that are settled and told.** After any true answer, a request to end it rests on a
/// settlement that this process told, or on an operator's statement. An end before the telling can't be asked for.
fn no_end_before_every_claim_is_told(run: SettleNode, Ghost(act): Ghost<Act>, told: Told) -> (out: Turn)
    requires run.asks(act), answered(act, told),
    ensures
        out matches Next::Ask(Act::End { log: Which::Served, given_up }, _) ==>
            (!given_up ==> settled_and_told()) && (given_up ==> stated()),
{
    run.on(told)
}

/// **The row goes last.** It is deleted only when both logs have ended or can't be born any more and nothing of them is left
/// without a ledger row, or when an operator gave them up.
fn the_row_goes_last(run: SettleNode, Ghost(act): Ghost<Act>, told: Told) -> (out: Turn)
    requires run.asks(act), answered(act, told),
    ensures
        out matches Next::Ask(Act::Forget, _) ==>
            stated() || (over(Which::Served) && over(Which::Probe) && let_go(Which::Served) && let_go(Which::Probe)),
{
    run.on(told)
}

/// **A missing log isn't an ended one.** Its birth can still be on its way, so it is made impossible first.
fn an_unborn_log_is_spent_before_the_row_goes(log: Which, given_up: bool) -> (out: Turn)
    ensures out matches Next::Ask(Act::Spend { log: named }, _) && named == log,
{
    let run = SettleNode { stage: Stage::Looking { log }, given_up };
    run.on(Told::Unborn)
}

/// **An unknown answer is never "done".** Without a statement every step that nobody can vouch for leaves the row.
fn an_unknown_answer_leaves_the_row(stage: Stage) -> (out: Turn)
    ensures out == stays(Stays::NotDone),
{
    let run = SettleNode { stage, given_up: false };
    run.on(Told::Not)
}

/// An open claim leaves the served log open, whether its end comes later or can't be found out.
fn an_open_claim_leaves_the_log_open(later: bool) -> (out: Turn)
    ensures out matches Next::Done(end) && end is Err,
{
    let run = SettleNode { stage: Stage::Settling, given_up: false };
    run.on(if later { Told::Waiting } else { Told::Undecided })
}

/// **A repeat gives the same end.** A process that finds everything done but the row deletes the row.
fn a_repeat_after_a_crash_ends_the_same(served_born: bool, probe_born: bool) -> (out: Turn)
    requires gone(),
    ensures out == Next::<Act, SettleNode, Result<(), Stays>>::Done(Ok(())),
{
    let first = match begin(false) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) };
    let second = match first.on(if served_born { Told::Ended } else { Told::Spent }) {
        Next::Ask(_, run) => run,
        Next::Done(end) => return Next::Done(end),
    };
    let looking = if served_born {
        match second.on(Told::Released) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) }
    } else {
        second
    };
    let then = match looking.on(if probe_born { Told::Ended } else { Told::Spent }) {
        Next::Ask(_, run) => run,
        Next::Done(end) => return Next::Done(end),
    };
    let last = if probe_born {
        match then.on(Told::Released) { Next::Ask(_, run) => run, Next::Done(end) => return Next::Done(end) }
    } else {
        then
    };
    last.on(Told::Forgotten)
}

/// One record of a served log: a claim, or the end of one.
ghost enum Record { Claim(int), End(int) }

/// The claim is among the first `through` records, and no end of it is.
spec fn open_at(records: Seq<Record>, through: int, claim: int) -> bool {
    (exists|at: int| 0 <= at < through && #[trigger] records[at] == Record::Claim(claim))
        && forall|at: int| 0 <= at < through ==> #[trigger] records[at] != Record::End(claim)
}

/// **The log ends behind the last record that was replayed.** The replay covers every position below the base of this node's own
/// seal, so an end that `covered_end` names leaves no claim of the log without its end.
fn the_end_covers_every_claim(
    own: bool, base: u64, owed: bool, Ghost(records): Ghost<Seq<Record>>,
) -> (out: Option<u64>)
    requires
        own ==> records.len() == base - 1,
        own && !owed ==> forall|claim: int| !#[trigger] open_at(records, base - 1, claim),
    ensures
        out matches Some(end) ==> end == records.len() && forall|claim: int| !#[trigger] open_at(records, end as int, claim),
{
    let end = covered_end(own, base, owed, false);
    proof {
        if let Some(last) = end { assert(last as int == base - 1); }
    }
    end
}

/// A claim can arrive between settlement and replay.
/// An end requested by the settler over such a claim needs an operator's statement even after successful settlement.
fn a_new_claim_requires_a_statement(
    run: SettleNode, told: Told, own: bool, base: u64, open: bool,
) -> (out: Option<u64>)
    requires run.asks(Act::Settle), answered(Act::Settle, told),
    ensures out matches Some(last) ==> {
        &&& own && last + 1 == base
        &&& open ==> stated()
        &&& settled_and_told() || stated()
    },
{
    match no_end_before_every_claim_is_told(run, Ghost(Act::Settle), told) {
        Next::Ask(Act::End { log: Which::Served, given_up }, _) => covered_end(own, base, open, given_up),
        _ => None,
    }
}

}
