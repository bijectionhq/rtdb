//! What a finished publication of a derived job says.

use crate::{contract::Law, derived_run::*};
use vstd::prelude::*;

verus! {

/// A published job has a catalog judgement and a live upload lease at the same position as its other evidence.
proof fn a_published_job_was_publishable<A, E>(answer: A)
    requires
        <DerivedRun<A> as Law<Ask, Told<A, E>, Result<A, Refusal<E>>>>::meets((), Ok(answer)),
        takes(answer),
    ensures exists|at: u64| #[trigger] landed(at) && settled(at) && judged(at) && sound(at)
        && claimed(at) && leased(at) && planned_under_all(at),
{
    let at = choose|at: u64| #[trigger] landed(at) && publishable(at);
    assert(landed(at) && settled(at) && judged(at) && sound(at) && claimed(at) && leased(at) && planned_under_all(at));
}

}
