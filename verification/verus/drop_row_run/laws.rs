//! Orders of events in which a row is deleted while others write it, and what a page of such rows remembers.

use crate::{contract::Next, drop_row_run::*};
use vstd::prelude::*;

verus! {

/// An absent row counts toward deletions only on readback of an uncertain delete.
fn absence_counts_only_at_settlement<R, D, F>(tally: Tally, settling: bool) -> (out: Option<Tally>)
    ensures out matches Some(page) && page.incomplete == tally.incomplete && page.live == tally.live
        && page.deleted == (if settling && tally.deleted < usize::MAX {
            (tally.deleted + 1) as usize
        } else { tally.deleted }),
{
    let stage = if settling { Stage::Settling } else { Stage::Deleting };
    let run = DropRowRun { stage };
    let end: Turn<R, D, F> = run.on(Told::Absent);
    match end {
        Next::Done(Ok(how)) => Some(tally.with(how)),
        _ => None,
    }
}

/// **Nothing is deleted before the last look at the caller's right.** A sweeper that lost its turn after it judged the row
/// deletes nothing.
fn a_sweeper_without_its_turn_deletes_nothing<R, D, F>(row: R) -> (out: Turn<R, D, F>)
    ensures out == ended::<R, D, F>(Dropped::Fenced),
{
    let run = DropRowRun { stage: Stage::Referring };
    let asked: Turn<R, D, F> = run.on(Told::Unreferred(row));
    match asked {
        Next::Ask(_, run) => run.on(Told::Fenced),
        other => other,
    }
}

/// **A delete without an answer is asked about, and only a reading that shows the row gone counts it.**
fn an_unknown_delete_counts_only_when_seen<R, D, F>(delete: D, absent: bool) -> (out: Turn<R, D, F>)
    ensures out == ended::<R, D, F>(if absent { Dropped::Deleted } else { Dropped::Unsettled }),
{
    let run = DropRowRun { stage: Stage::Deleting };
    let asked: Turn<R, D, F> = run.on(Told::Unknown(delete));
    match asked {
        Next::Ask(_, run) => run.on(if absent { Told::Absent } else { Told::Pending }),
        other => other,
    }
}

/// **A row stays where nobody can tell whether something refers to it**, and the page comes back to it.
fn what_cannot_be_judged_stays<R, D, F>(tally: Tally) -> (out: Option<Tally>)
    ensures out matches Some(page) && page.incomplete && page.deleted == tally.deleted,
{
    let run = DropRowRun { stage: Stage::Referring };
    let end: Turn<R, D, F> = run.on(Told::Unreadable);
    match end {
        Next::Done(Ok(how)) => Some(tally.with(how)),
        _ => None,
    }
}

/// **A page that left a row nobody judged stays unclean**, whatever rows come after it.
fn a_contested_row_is_not_forgotten(tally: Tally, after: Dropped) -> (out: Tally)
    ensures out.incomplete,
{
    tally.with(Dropped::Replaced).with(after)
}

}
