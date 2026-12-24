//! Orders of events in which a segment registers for collection while a cleaner takes the hint of an empty row.

use crate::{contract::{Law, Next}, lease_edit_run::*};
use vstd::prelude::*;

verus! {

/// **A registration writes its hint before its row.** `demand_run` takes this for granted when it deletes a hint: a row that
/// got its first segment since then has a later hint.
proof fn a_first_segment_follows_its_hint<H, F>(run: LeaseEditRun, row: H)
    requires <LeaseEditRun as Law<Act<H>, Told<H, F>, End<F>>>::awaits(&run, Act::Store(row)), first_segment(row),
    ensures hinted(row),
{
}

/// **Without its hint a first segment is not stored.**
fn a_lost_hint_stores_no_row<H, F>(row: H) -> (out: Turn<H, F>)
    ensures out == ended::<H, F>(Err(Unfinished::Moved)),
{
    let run = LeaseEditRun { stage: Stage::Reading };
    let asked: Turn<H, F> = run.on(Told::Changed { first: true, row });
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

/// **A cleaner that wrote the row again after the hint was sent makes the registration start anew.**
fn a_row_that_moved_is_read_again<H, F>(row: H, hinted_row: H) -> (out: Turn<H, F>)
    ensures out == ended::<H, F>(Err(Unfinished::Moved)),
{
    let run = LeaseEditRun { stage: Stage::Reading };
    let asked: Turn<H, F> = run.on(Told::Changed { first: true, row });
    let asked: Turn<H, F> = match asked {
        Next::Ask(_, run) => run.on(Told::Hinted(hinted_row)),
        other => other,
    };
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

}
