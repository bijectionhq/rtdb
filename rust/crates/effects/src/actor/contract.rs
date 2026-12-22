//! What an actor decides, apart from how its decisions are carried out.
//!
//! A core takes one message at a time and answers with its next state and the effects to start. It awaits nothing, reads
//! no clock and holds no handle, so its state after any run follows from the messages alone. [`drive`](super::drive) is
//! the one loop that carries effects out. It gives each started effect back as exactly one message, and that is all the
//! contract of [`ActorCore::step`] assumes of it: the invariant relates the state to the effects still running.
//!
//! `every_run_keeps_the_invariant` is the law of that loop for every core, however arrivals and completions interleave.
//! An actor's own proof area mounts this file, so an actor proves its step and takes the law of the loop from here.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::{multiset::Multiset, prelude::*};

#[cfg(not(verus_keep_ghost))]
pub trait Law<M, E> {}
#[cfg(not(verus_keep_ghost))]
impl<M, E, C> Law<M, E> for C {}

#[cfg(verus_keep_ghost)]
verus! {
    /// What the proof of a core states about it. Ordinary builds have no such items.
    pub trait Law<M, E>: Sized {
        /// The invariant, between the state and the effects that were started and have not answered.
        spec fn holds(&self, running: Multiset<E>) -> bool;

        /// Whether `message` can come from outside, answering no effect.
        spec fn arrives(message: M) -> bool;

        /// Whether `effect` can answer with `message`.
        spec fn answers(effect: E, message: M) -> bool;
    }
}

/// The state of an actor and its one transition. `M` is what it is told, and `E` is what it starts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait ActorCore<M, E>: Law<M, E> + Sized {
    /// Total: a message that the state does not expect changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            forall|running: Multiset<E>| #[trigger] self.holds(running) && Self::arrives(message)
                ==> out.0.holds(running.add(out.1@.to_multiset())),
            forall|running: Multiset<E>, done: E|
                #[trigger] self.holds(running) && running.count(done) > 0 && #[trigger] Self::answers(done, message)
                ==> out.0.holds(running.remove(done).add(out.1@.to_multiset())),
    ))]
    fn step(self, message: M) -> (Self, Vec<E>);
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Any schedule of the loop: what comes next, and which running effect it answers, if it answers one.
    pub trait Schedule<M, E, C: Law<M, E>> {
        fn next(&mut self, running: Ghost<Multiset<E>>) -> (out: (M, Ghost<Option<E>>))
            ensures
                match out.1@ {
                    None => C::arrives(out.0),
                    Some(done) => running@.count(done) > 0 && C::answers(done, out.0),
                };
    }

    /// The loop of `drive`, for any core, any schedule and any number of turns.
    pub fn every_run_keeps_the_invariant<M, E, C: ActorCore<M, E>, T: Schedule<M, E, C>>(
        core: C, running: Ghost<Multiset<E>>, schedule: &mut T, turns: usize,
    ) -> (out: (C, Ghost<Multiset<E>>))
        requires core.holds(running@),
        ensures out.0.holds(out.1@),
    {
        let mut core = core;
        let ghost mut live = running@;
        let mut left = turns;
        while left > 0
            invariant core.holds(live),
            decreases left,
        {
            let (message, answered) = schedule.next(Ghost(live));
            let (next, started) = core.step(message);
            proof {
                live = match answered@ {
                    None => live.add(started@.to_multiset()),
                    Some(done) => live.remove(done).add(started@.to_multiset()),
                };
            }
            core = next;
            left -= 1;
        }
        (core, Ghost(live))
    }
}
