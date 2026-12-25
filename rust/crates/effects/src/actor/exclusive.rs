//! What an actor decides that does one thing at a time.
//!
//! Such an actor holds something that only one act may use at once: a log seat, a provider listing, a page's position. So
//! its state says which act it is in the middle of, or that it rests, and to which sources it listens meanwhile and in
//! which order. [`drive_exclusive`](super::drive_exclusive) is the one loop that carries this out.
//!
//! An act ends with exactly one message: its own answer, or the news of a source that the state let interrupt it. An
//! interrupted act is dropped before the core is told, so a state never has to account for an act it left.
//!
//! `every_turn_keeps_the_invariant` is the law of that loop for every core. An actor's own proof area mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a state does until the next message.
#[cfg_attr(verus_keep_ghost, verus_verify)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
pub enum Posture<E> {
    /// Nothing runs. The next message comes from a source.
    Resting,
    /// The act runs alone. Only a source outside the actor's own holdings can end it early.
    Acting(E),
    /// Nothing runs, and no message comes any more.
    Ended,
}

#[cfg(not(verus_keep_ghost))]
pub trait ExclusiveLaw {}
#[cfg(not(verus_keep_ghost))]
impl<C> ExclusiveLaw for C {}

#[cfg(verus_keep_ghost)]
verus! {
    /// What the proof of a core states about it. Ordinary builds have no such items.
    pub trait ExclusiveLaw: Sized {
        /// The invariant of the state.
        spec fn holds(&self) -> bool;
    }
}

/// The state of an actor that does one thing at a time.
#[cfg_attr(verus_keep_ghost, verus_verify)]
pub trait ExclusiveCore: ExclusiveLaw + Sized {
    /// The name of a source of news.
    type Source;
    /// What the actor is told.
    type Message;
    type Act;

    /// Total: a message that the state does not expect changes nothing.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures self.holds() ==> out.holds()))]
    fn step(self, message: Self::Message) -> Self;

    fn posture(&self) -> Posture<Self::Act>;

    /// The place of `source` among those the state listens to, the lowest first, or `None` where it does not listen.
    ///
    /// The driver never polls a source without a place, so a source that has ended for good MUST have none.
    fn rank(&self, source: Self::Source) -> Option<u8>;
}

#[cfg(verus_keep_ghost)]
verus! {
    /// Any world around the actor: which message ends its rest or its act.
    pub trait World<C: ExclusiveCore> {
        fn next(&mut self, core: &C) -> C::Message;
    }

    /// The loop of `drive_exclusive`, for any core, any world and any number of turns.
    pub fn every_turn_keeps_the_invariant<C: ExclusiveCore, W: World<C>>(
        core: C, world: &mut W, turns: usize,
    ) -> (out: C)
        requires core.holds(),
        ensures out.holds(),
    {
        let mut core = core;
        let mut left = turns;
        while left > 0
            invariant core.holds(),
            decreases left,
        {
            let message = world.next(&core);
            core = core.step(message);
            left -= 1;
        }
        core
    }
}
