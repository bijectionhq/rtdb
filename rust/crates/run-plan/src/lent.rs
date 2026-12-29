//! A plan whose port needs one owner to itself.
//!
//! The port of [`drive`](super::drive) is shared, so it can't keep a `&mut`. Here the owner travels with the request and
//! comes back with the answer, so only the request under way has it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use super::contract::leads;
use super::contract::{Law, Next, Plan};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The plan `P`, whose requests carry the owner that the port works on.
pub struct Lent<P>(P);

#[cfg(verus_keep_ghost)]
verus! {

impl<Q, A, E, P: Law<Q, A, E>, C> Law<(Q, C), (A, C), (E, C)> for Lent<P> {
    type Goal = <P as Law<Q, A, E>>::Goal;

    closed spec fn goal(&self) -> Self::Goal { <P as Law<Q, A, E>>::goal(&self.0) }

    closed spec fn awaits(&self, request: (Q, C)) -> bool { <P as Law<Q, A, E>>::awaits(&self.0, request.0) }

    open spec fn answers(request: (Q, C), answer: (A, C)) -> bool { <P as Law<Q, A, E>>::answers(request.0, answer.0) }

    open spec fn meets(goal: Self::Goal, end: (E, C)) -> bool { <P as Law<Q, A, E>>::meets(goal, end.0) }

    closed spec fn left(&self) -> (nat, nat) { <P as Law<Q, A, E>>::left(&self.0) }
}

}

/// `first` with `owner` in the hands of whoever answers it. The run gives the owner back with its end.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        forall|goal: <P as Law<Q, A, E>>::Goal| #[trigger] leads::<Q, A, E, P>(first, goal)
            ==> leads::<(Q, C), (A, C), (E, C), Lent<P>>(out, goal),
        first matches Next::Ask(_, plan) ==> (out matches Next::Ask(_, lent)
            && <Lent<P> as Law<(Q, C), (A, C), (E, C)>>::left(&lent) == <P as Law<Q, A, E>>::left(&plan)),
        first is Done ==> out is Done,
))]
pub fn lent<Q, A, E, P: Plan<Q, A, E>, C>(first: Next<Q, P, E>, owner: C) -> Next<(Q, C), Lent<P>, (E, C)> {
    match first {
        Next::Ask(request, plan) => Next::Ask((request, owner), Lent(plan)),
        Next::Done(end) => Next::Done((end, owner)),
    }
}

#[cfg(not(verus_keep_ghost))]
impl<Q, A, E, P: Law<Q, A, E>, C> Law<(Q, C), (A, C), (E, C)> for Lent<P> {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<Q, A, E, P: Plan<Q, A, E>, C> Plan<(Q, C), (A, C), (E, C)> for Lent<P> {
    fn step(self, answer: (A, C)) -> Next<(Q, C), Self, (E, C)> {
        let (told, owner) = answer;
        lent::<Q, A, E, P, C>(<P as Plan<Q, A, E>>::step(self.0, told), owner)
    }
}
