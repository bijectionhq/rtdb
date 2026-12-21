#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A call starts clean. An outstanding send or an occupied key whose
/// intent has yet to be compared leaves the operation in doubt.
/// Only a recorded decision for this key can settle earlier doubt.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Standing {
    Clean,
    InDoubt,
}

/// Classify the reply before any retry wait can be interrupted.
#[cfg_attr(not(verus_keep_ghost), derive(Debug))]
pub(crate) enum Attempt<T, E> {
    Answer(T),
    Refused(E),
    Uncertain(E),
}

impl Standing {
    /// Dropping an outstanding send runs no reply handler.
    #[cfg_attr(verus_keep_ghost, verus_spec(prior => ensures
        prior == *old(self),
        *final(self) == Standing::InDoubt,
    ))]
    pub(super) fn mark_uncertain(&mut self) -> Self {
        let prior = *self;
        *self = Self::InDoubt;
        prior
    }

    /// A response about this send alone cannot discharge an earlier one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires reply matches Err(error) ==> call_requires(uncertain, (&error,)),
        ensures
            reply matches Ok(answer) ==> out == (self, Attempt::Answer(answer)),
            reply matches Err(error) ==>
                exists|pending: bool| #[trigger] call_ensures(uncertain, (&error,), pending)
                    && out == if pending {
                        (Standing::InDoubt, Attempt::Uncertain(error))
                    } else { (self, Attempt::Refused(error)) },
    ))]
    pub(super) fn answered<T, E, F: Fn(&E) -> bool>(
        self, reply: Result<T, E>, uncertain: F,
    ) -> (Self, Attempt<T, E>) {
        match reply {
            Ok(answer) => (self, Attempt::Answer(answer)),
            Err(error) if uncertain(&error) => (Self::InDoubt, Attempt::Uncertain(error)),
            Err(error) => (self, Attempt::Refused(error)),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self is InDoubt ==> call_requires(mark, (error,)),
        ensures
            self is Clean ==> out == error,
            self is InDoubt ==> call_ensures(mark, (error,), out),
    ))]
    pub(super) fn settle<E, F: Fn(E) -> E>(self, error: E, mark: F) -> E {
        match self {
            Self::Clean => error,
            Self::InDoubt => mark(error),
        }
    }
}
