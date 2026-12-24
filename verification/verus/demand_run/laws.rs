//! Orders of events in which a registration meets the cleanup of the hint that leads to it.

use crate::{contract::{Law, Next}, demand_run::*};
use vstd::prelude::*;

verus! {

/// **A registration that wins the row keeps its hint.**
fn a_registration_that_won_keeps_its_hint<H, T, F>(row: H, hint: T) -> (out: Turn<H, T, F>)
    ensures out == ended::<H, T, F>(Ok(false)),
{
    let run = DemandRun { stage: Stage::ReadingRow };
    let asked: Turn<H, T, F> = run.on(Told::Empty(row));
    let Next::Ask(_, run) = asked else { return asked };
    let asked: Turn<H, T, F> = run.on(Told::Hint(hint));
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

/// **A hint goes only once its writer can store no segment by it.**
proof fn a_deleted_hint_leads_to_nothing<H, T, F>(run: DemandRun<H>, hint: T)
    requires <DemandRun<H> as Law<Act<H, T>, Told<H, T, F>, End<F>>>::awaits(&run, Act::Unhint(hint)),
    ensures outdated(hint) || sealed(),
{
}

}
