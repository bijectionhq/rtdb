//! Orders of events in which the row of the key leases moves while a change of it is under way.

use crate::{contract::Next, lease_edit_run::*};
use vstd::prelude::*;

verus! {

/// An unchanged row needs no write. A changed row needs another attempt exactly when the comparison lost.
fn only_a_lost_change_retries<H, F>(row: H, same: bool, stored: bool)
    -> (out: Option<(bool, Option<Result<(), Stop<F>>>)>)
    ensures out == Some((!same, if same || stored { Some(Ok(())) } else { None })),
{
    let run = LeaseEditRun { stage: Stage::Reading };
    let edit: Turn<H, F> = run.on(edit_step(same, row));
    match edit {
        Next::Done(end) => Some((false, retry_step(end))),
        Next::Ask(Act::Store(_), writing) => match writing.on(store_step::<H, F>(stored)) {
            Next::Done(end) => Some((true, retry_step(end))),
            _ => None,
        },
        _ => None,
    }
}

/// An ambiguous store failure reaches the caller with its original cause.
fn a_failed_store_stops_the_attempt<H, F>(error: F) -> (out: Option<Result<(), Stop<F>>>)
    ensures out == Some(Err(Stop::<F>::Failed(error))),
{
    let run = LeaseEditRun { stage: Stage::Storing };
    let result: Turn<H, F> = run.on(Told::Failed(error));
    match result {
        Next::Done(end) => retry_step(end),
        Next::Ask(_, _) => None,
    }
}

/// **A change that lost the row to another writer is made anew.** Nobody hears that it stands.
fn a_row_that_moved_is_read_again<H, F>(row: H) -> (out: Turn<H, F>)
    ensures out == ended::<H, F>(Err(Unfinished::Moved)),
{
    let run = LeaseEditRun { stage: Stage::Reading };
    let asked: Turn<H, F> = run.on(Told::Changed(row));
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

}
