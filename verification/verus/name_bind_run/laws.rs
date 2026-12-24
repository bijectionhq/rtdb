//! Orders of events in which a name is bound while somebody else wants it.

use crate::{contract::{Law, Next}, name_bind_run::*};
use vstd::prelude::*;

verus! {

/// **A name is bound only over its reservation, and only to a database that has its route.**
proof fn a_binding_stands_on_its_reservation<H, R, F>(run: BindRun<F>, held: H, route: R)
    requires <BindRun<F> as Law<Act<H, R>, Told<H, R, F>, End<R, F>>>::awaits(&run, Act::Bind(held, route)),
    ensures reserves(held), leads_there(route),
{
}

/// **A binding that lost its register is not told as done.** The database has its route by then, and the name can be another's.
fn a_lost_binding_is_not_told<H, R, F>(held: H, same: H, route: R) -> (out: Turn<H, R, F>)
    ensures out == ended::<H, R, F>(Err(Unfinished::Again)),
{
    let run = BindRun { stage: Stage::Reading };
    let asked: Turn<H, R, F> = run.on(Told::Reserved(held));
    let asked: Turn<H, R, F> = match asked {
        Next::Ask(_, run) => run.on(Told::Claimed(same, route)),
        other => other,
    };
    match asked {
        Next::Ask(_, run) => run.on(Told::Moved),
        other => other,
    }
}

/// **A sent reservation binds nothing.** Whoever sent it reads the register again.
fn a_sent_reservation_is_read_again<H, R, F>(held: H) -> (out: Turn<H, R, F>)
    ensures out == ended::<H, R, F>(Err(Unfinished::Again)),
{
    let run = BindRun { stage: Stage::Reading };
    let asked: Turn<H, R, F> = run.on(Told::Free(held));
    match asked {
        Next::Ask(_, run) => run.on(Told::Sent),
        other => other,
    }
}

}
