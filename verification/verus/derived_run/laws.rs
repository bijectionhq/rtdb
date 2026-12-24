//! What a finished publication of a derived job says.

use crate::{contract::Law, derived_run::*};
use vstd::prelude::*;

verus! {

/// Where the writer tells a job that its files are published, the log holds the record at a position where every erase of
/// this database was known, the objects were stored and claimed, and the ledgers held nothing newer than the plan.
proof fn a_published_job_was_publishable<A, E>(answer: A)
    requires
        <DerivedRun<A> as Law<Ask, Told<A, E>, Result<A, Refusal<E>>>>::meets((), Ok(answer)),
        takes(answer),
    ensures exists|at: u64| #[trigger] landed(at) && settled(at) && sound(at) && claimed(at) && planned_under_all(at),
{
    let at = choose|at: u64| #[trigger] landed(at) && publishable(at);
    assert(landed(at) && settled(at) && sound(at) && claimed(at) && planned_under_all(at));
}

}
