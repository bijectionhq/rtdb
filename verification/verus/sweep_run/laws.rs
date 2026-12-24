//! Orders of events in which a page is listed, published and swept.

use crate::{contract::{Law, Next}, sweep_run::*};
use vstd::prelude::*;

verus! {

/// **Nothing is deleted below the head of the listing.** A publication that was staged over that head can still land and name a
/// listed page.
fn a_head_that_stands_deletes_nothing<H, N, F>(seen: u64, head: H, still: H) -> (out: Turn<H, N, F>)
    ensures out == ended::<H, N, F>(Ok(Swept::Later)),
{
    let run = SweepRun { seen, stage: Stage::Looking };
    let asked: Turn<H, N, F> = run.on(Told::Head(head, seen));
    match asked {
        Next::Ask(_, run) => run.on(Told::Head(still, seen)),
        other => other,
    }
}

/// **A writer that moves the head first keeps its pages**: the round looks again another time.
fn a_lost_move_deletes_nothing<H, N, F>(seen: u64, head: H) -> (out: Turn<H, N, F>)
    ensures out == ended::<H, N, F>(Ok(Swept::Later)),
{
    let run = SweepRun { seen, stage: Stage::Looking };
    let asked: Turn<H, N, F> = run.on(Told::Head(head, seen));
    match asked {
        Next::Ask(_, run) => run.on(Told::NotNow),
        other => other,
    }
}

/// **The deletes go by the names of a later head than the listing's.**
proof fn a_delete_goes_by_a_later_head<H, N, F>(run: SweepRun, names: N)
    requires <SweepRun as Law<Act<H, N>, Told<H, N, F>, End<F>>>::awaits(&run, Act::Delete(names)),
    ensures beyond(names, run.seen),
{
}

}
