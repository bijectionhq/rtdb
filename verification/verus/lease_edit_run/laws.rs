//! Orders of events in which the row of the key leases moves while a change of it is under way.

use crate::{contract::Next, lease_edit_run::*};
use vstd::prelude::*;

verus! {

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
