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
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub enum Posture<E> {
    /// Nothing runs. The next message comes from a source.
    Resting,
    /// The act runs alone. Only a source outside the actor's own holdings can end it early.
    Acting(E),
    /// Nothing runs, and no message comes any more.
    Ended,
}

/// Each exclusive core implements this marker where Verus states its invariant.
///
/// ```compile_fail,E0277
/// use rtdb_effects::actor::exclusive::ExclusiveLaw;
/// struct Unmodeled;
/// fn require_law<C: ExclusiveLaw>() {}
/// require_law::<Unmodeled>();
/// ```
#[cfg(not(verus_keep_ghost))]
pub trait ExclusiveLaw: Sized {}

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
    /// Whether the turn at `at` takes its message through the shipped step.
    pub open spec fn turned<C: ExclusiveCore>(states: Seq<C>, messages: Seq<C::Message>, at: int) -> bool {
        call_ensures(C::step, (states[at], messages[at]), states[at + 1])
    }

    /// Whether `messages` lead through `states`. Any message may end a rest or an act.
    pub open spec fn runs<C: ExclusiveCore>(states: Seq<C>, messages: Seq<C::Message>) -> bool {
        &&& states.len() == messages.len() + 1
        &&& forall|at: int| 0 <= at < messages.len() ==> #[trigger] turned(states, messages, at)
    }

    /// The loop of `drive_exclusive`, for any core, any messages and any number of turns. That the async loop takes such
    /// turns is read, not proved.
    pub proof fn every_turn_keeps_the_invariant<C: ExclusiveCore>(
        states: Seq<C>, messages: Seq<C::Message>, count: nat,
    )
        requires runs(states, messages), states[0].holds(), count <= messages.len(),
        ensures states[count as int].holds(),
        decreases count,
    {
        if count > 0 {
            let last = count - 1;
            every_turn_keeps_the_invariant(states, messages, last as nat);
            assert(states[last].holds());
            assert(turned(states, messages, last));
        }
    }
}
