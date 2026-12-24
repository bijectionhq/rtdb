//! The one loop that runs a [`Plan`].
//!
//! `verification/verus/plan_driver` proves this body as it stands.

#![allow(unexpected_cfgs)]

use core::future::Future;

use super::contract::{Next, Plan};
#[cfg(verus_keep_ghost)]
use super::contract::leads;
#[cfg(verus_keep_ghost)]
use vstd::{future::*, prelude::*};

#[cfg(verus_keep_ghost)]
verus! {
    /// Every answer that `port` completes with is a true one.
    #[verifier::prophetic]
    pub open spec fn truthful<Q, A, E, X, P: Plan<Q, A, E>, T: Fn(Q) -> F, F: Future<Output = Result<A, X>>>(
        port: T,
    ) -> bool {
        forall|request: Q, told: F| #[trigger] port.ensures((request,), told) ==> {
            &&& told.obeys_future_laws()
            &&& told.awaited() ==> (told@ matches Ok(answer) ==> P::answers(request, answer))
        }
    }

    /// How many answers can still be asked for. An end asks for none.
    pub open spec fn turns<Q, A, E, P: Plan<Q, A, E>>(next: Next<Q, P, E>) -> (nat, nat) {
        match next {
            Next::Ask(_, plan) => (plan.left().0, plan.left().1 + 1),
            Next::Done(_) => (0, 0),
        }
    }
}

/// A fault `X` of the port may end a run of these requests, unheard by the plan. Implement it for requests that only read.
/// After an act the plan must hear what became of it.
pub trait MayStop<X> {}

/// Runs a plan from its first request to its end. `port` answers one request, and its failure ends the run.
///
/// Requests are sent one after another, each only once the one before it was answered. Dropping the future drops the plan
/// and the request that is under way.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|request: Q| port.requires((request,)),
    ensures
        forall|goal: P::Goal| #[trigger] leads::<Q, A, E, P>(first, goal) && truthful::<Q, A, E, X, P, T, F>(port)
            ==> (out matches Ok(end) ==> P::meets(goal, end)),
))]
pub async fn drive<Q, A, E, X, P, T, F>(first: Next<Q, P, E>, port: T) -> Result<E, X>
where
    Q: MayStop<X>,
    P: Plan<Q, A, E>,
    T: Fn(Q) -> F,
    F: Future<Output = Result<A, X>>,
{
    let mut next = first;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            forall|request: Q| port.requires((request,)),
            forall|goal: P::Goal| #[trigger] leads::<Q, A, E, P>(first, goal) && truthful::<Q, A, E, X, P, T, F>(port)
                ==> leads::<Q, A, E, P>(next, goal),
        decreases turns::<Q, A, E, P>(next).0, turns::<Q, A, E, P>(next).1,
    ))]
    loop {
        match next {
            Next::Ask(request, plan) => match port(request).await {
                Ok(answer) => next = plan.step(answer),
                Err(fault) => return Err(fault),
            },
            Next::Done(end) => return Ok(end),
        }
    }
}
