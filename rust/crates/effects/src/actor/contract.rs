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

/// The message and effect types for which a core states its invariant.
#[cfg(not(verus_keep_ghost))]
pub trait Law<M, E>: Sized {}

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

    /// Whether `next`, beside the effects `started`, keeps the invariant of `core`, whatever runs when `message` comes:
    /// as an arrival, or as the answer of one running effect. Verus loses a quantifier that stands bare in a contract when
    /// a proof reads it through `call_ensures`, so it has a name.
    pub open spec fn keeps<M, E, C: Law<M, E>>(core: C, message: M, next: C, started: Seq<E>) -> bool {
        &&& forall|running: Multiset<E>| #[trigger] core.holds(running) && C::arrives(message)
            ==> next.holds(running.add(started.to_multiset()))
        &&& forall|running: Multiset<E>, done: E|
            #[trigger] core.holds(running) && running.count(done) > 0 && #[trigger] C::answers(done, message)
            ==> next.holds(running.remove(done).add(started.to_multiset()))
    }
}

/// The state of an actor and its one transition. `M` is what it is told, and `E` is what it starts.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait ActorCore<M, E>: Law<M, E> + Sized {
    /// Total: a message that the state does not expect changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures keeps(self, message, out.0, out.1@),
    ))]
    fn step(self, message: M) -> (Self, Vec<E>);
}

#[cfg(verus_keep_ghost)]
verus! {
    /// One turn of the loop: what the core is told, which running effect that answers, if it answers one, and what the
    /// step starts.
    pub ghost struct Turn<M, E> {
        pub message: M,
        pub answered: Option<E>,
        pub started: Vec<E>,
    }

    /// The effects that run after `turn`, where `live` ran before it.
    pub open spec fn running_after<M, E>(live: Multiset<E>, turn: Turn<M, E>) -> Multiset<E> {
        match turn.answered {
            None => live.add(turn.started@.to_multiset()),
            Some(done) => live.remove(done).add(turn.started@.to_multiset()),
        }
    }

    /// Whether the turn at `at` hears an arrival or the answer of a running effect, and takes it through the shipped step.
    pub open spec fn turned<M, E, C: ActorCore<M, E>>(
        cores: Seq<C>, lives: Seq<Multiset<E>>, turns: Seq<Turn<M, E>>, at: int,
    ) -> bool {
        &&& turns[at].answered is None ==> C::arrives(turns[at].message)
        &&& turns[at].answered matches Some(done) ==> lives[at].count(done) > 0 && C::answers(done, turns[at].message)
        &&& call_ensures(C::step, (cores[at], turns[at].message), (cores[at + 1], turns[at].started))
        &&& lives[at + 1] == running_after(lives[at], turns[at])
    }

    /// Whether `turns` lead through the states `cores`, beside which the effects `lives` run.
    pub open spec fn runs<M, E, C: ActorCore<M, E>>(
        cores: Seq<C>, lives: Seq<Multiset<E>>, turns: Seq<Turn<M, E>>,
    ) -> bool {
        &&& cores.len() == turns.len() + 1
        &&& lives.len() == turns.len() + 1
        &&& forall|at: int| 0 <= at < turns.len() ==> #[trigger] turned(cores, lives, turns, at)
    }

    /// The loop of `drive`, for any core, any schedule and any number of turns. That the async loop takes such turns is
    /// read, not proved.
    pub proof fn every_run_keeps_the_invariant<M, E, C: ActorCore<M, E>>(
        cores: Seq<C>, lives: Seq<Multiset<E>>, turns: Seq<Turn<M, E>>, count: nat,
    )
        requires runs(cores, lives, turns), cores[0].holds(lives[0]), count <= turns.len(),
        ensures cores[count as int].holds(lives[count as int]),
        decreases count,
    {
        if count > 0 {
            let last = count - 1;
            every_run_keeps_the_invariant(cores, lives, turns, last as nat);
            assert(cores[last].holds(lives[last]));
            assert(turned(cores, lives, turns, last));
        }
    }
}
