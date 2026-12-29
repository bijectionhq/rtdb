//! What a plan decides, and the law that every plan keeps.
//!
//! A plan's proof area mounts this file, so a plan proves its [`step`](Plan::step) and takes the law of the driver from
//! `verification/verus/plan_driver`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What comes next: a request, with the plan that waits for its answer, or the end.
pub enum Next<Q, P, E> {
    Ask(Q, P),
    Done(E),
}

/// Each plan keeps its marker for the request, answer and end types of its proof.
///
/// ```compile_fail,E0277
/// use rtdb_run_plan::contract::Law;
/// struct Unmodeled;
/// fn needs_law<P: Law<(), u8, u64>>() {}
/// needs_law::<Unmodeled>();
/// ```
#[cfg(not(verus_keep_ghost))]
pub trait Law<Q, A, E>: Sized {}

#[cfg(verus_keep_ghost)]
verus! {
    /// What the proof of a plan states about it. Ordinary builds have no such items.
    pub trait Law<Q, A, E>: Sized {
        /// What the run was started for. No step changes it.
        type Goal;

        spec fn goal(&self) -> Self::Goal;

        /// The plan is sound, and `request` is the one whose answer it waits for.
        spec fn awaits(&self, request: Q) -> bool;

        /// `answer` is a true answer to `request`. This is all that a plan assumes of its port.
        spec fn answers(request: Q, answer: A) -> bool;

        /// `end` is what a run for `goal` owes its caller.
        spec fn meets(goal: Self::Goal, end: E) -> bool;

        /// What is left to ask, larger part first. Every step makes it smaller, whatever the answer was.
        spec fn left(&self) -> (nat, nat);
    }

    pub open spec fn fewer(next: (nat, nat), before: (nat, nat)) -> bool {
        next.0 < before.0 || (next.0 == before.0 && next.1 < before.1)
    }

    /// `next` is on its way to an end that `goal` allows, or is one.
    pub open spec fn leads<Q, A, E, P: Law<Q, A, E>>(next: Next<Q, P, E>, goal: P::Goal) -> bool {
        match next {
            Next::Ask(request, plan) => plan.awaits(request) && plan.goal() == goal,
            Next::Done(end) => P::meets(goal, end),
        }
    }
}

/// A decision that needs answers from outside. `Q` is what it asks, `A` what it is told, and `E` how it ends: with a
/// `Result` whose error is the plan's own enum, never an `Anomaly`, which the caller makes.
///
/// A plan reads no clock, awaits nothing and holds no handle. A plan that asks for different things has an enum of requests
/// and one of answers, and ends with a refusal of its own where an answer does not fit its request.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait Plan<Q, A, E>: Law<Q, A, E> + Sized {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|request: Q| #[trigger] self.awaits(request) && #[trigger] Self::answers(request, answer)
                ==> leads::<Q, A, E, Self>(out, self.goal()),
            out matches Next::Ask(_, plan) ==> fewer(plan.left(), self.left()),
    ))]
    fn step(self, answer: A) -> Next<Q, Self, E>;
}
