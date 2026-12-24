//! What a caller may conclude from one request, and what it may do next.
//!
//! A request was decided, was refused for good, may have applied, or did nothing this time. [`Outcome`] keeps the four
//! apart. Each combinator keeps the [`Fate`] of an undecided request, so a request that may have applied is never told as
//! a refusal, and a refusal is never sent again.
//!
//! `verification/verus/outcome` and `verification/verus/segment_boundary` mount this file. Link area `outcome` ties its
//! decisions to Lean `RTDB.Core.Outcome`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether a refused or interrupted operation may have mutated durable state (Amendment 9).
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum OutcomeEffect {
    NotApplied,
    MayHaveApplied,
}

/// Closed, payload-free action an automatic, key-agnostic retrier takes from `Kind` alone.
/// Never transmitted on a wire; clients compute it from the typed `Kind`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Retry {
    /// Definite refusal or client-requested stop: do not retry automatically.
    Never,
    /// Re-run after caller backoff, floored by any diagnosed `retry_after`, within caller budget.
    Later,
    /// Outcome is unknown: do not re-run blindly; re-run under a held `Client` key, read status by key, or reconcile.
    ResolveFirst,
    /// Another node of the pool may take this request now; try the next candidate without reading `retry_after`.
    Now,
}

/// How an unknown fate can be settled.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Recourse {
    /// The same request may be sent again under the same key: whoever decides compares the key first.
    SameKey,
    /// Only the receipt of the key, or an operator, can settle it. Nothing is sent again.
    Resolve,
}

/// What is known of a request that was not decided.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Fate {
    /// Nothing was applied, and the same request is refused again.
    Refused,
    /// It may have applied.
    Unknown { recourse: Recourse },
    /// Nothing was applied, and a later attempt may be decided.
    Transient,
}

/// What a caller that holds one key may do with that key next.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Turn {
    /// End the call.
    Stop,
    /// Send after a wait. The answered send did nothing.
    Again,
    /// Send after a wait, under the same key only. The answered send may have applied.
    SameKey,
}

/// Who reads the cause of an undecided request.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Audience {
    /// Runs the deployment, and may read every cause.
    Operator,
    /// Sent the request. A private cause is withheld from it.
    Client,
}

/// Whether an earlier send of the same key may still be decided. Only a recorded decision under the key settles doubt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: outcome
pub enum Standing {
    Clean,
    InDoubt,
}

/// The answer to one request.
#[must_use]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Outcome<T, E> {
    Decided(T),
    /// See [`Fate::Refused`].
    Refused(E),
    /// See [`Fate::Unknown`].
    UnknownFate { recourse: Recourse, evidence: E },
    /// See [`Fate::Transient`].
    Transient(E),
}

#[cfg(verus_keep_ghost)]
verus! {

/// `prior_unknown`: the reply cannot say what an earlier use of the key did. `interrupted`: the reply says that waiting
/// ended, and not that the work did.
// lean-link: outcome = RTDB.Core.Outcome.classify
pub open spec fn classify_spec(effect: OutcomeEffect, retry: Retry, prior_unknown: bool, interrupted: bool) -> Fate {
    if prior_unknown {
        Fate::Unknown { recourse: Recourse::Resolve }
    } else if interrupted {
        Fate::Unknown { recourse: Recourse::SameKey }
    } else {
        match effect {
            OutcomeEffect::MayHaveApplied => match retry {
                Retry::Now => Fate::Unknown { recourse: Recourse::SameKey },
                Retry::Later => Fate::Unknown { recourse: Recourse::SameKey },
                Retry::Never => Fate::Unknown { recourse: Recourse::Resolve },
                Retry::ResolveFirst => Fate::Unknown { recourse: Recourse::Resolve },
            },
            OutcomeEffect::NotApplied => match retry {
                Retry::Now => Fate::Transient,
                Retry::Later => Fate::Transient,
                Retry::Never => Fate::Refused,
                Retry::ResolveFirst => Fate::Unknown { recourse: Recourse::Resolve },
            },
        }
    }
}

// lean-link: outcome = RTDB.Core.Outcome.turn
pub open spec fn turn_spec(fate: Fate) -> Turn {
    match fate {
        Fate::Refused => Turn::Stop,
        Fate::Transient => Turn::Again,
        Fate::Unknown { recourse } => match recourse {
            Recourse::SameKey => Turn::SameKey,
            Recourse::Resolve => Turn::Stop,
        },
    }
}

// lean-link: outcome = RTDB.Core.Outcome.standingAfter
pub open spec fn standing_after(prior: Standing, fate: Fate) -> Standing {
    match fate {
        Fate::Refused => prior,
        Fate::Transient => prior,
        Fate::Unknown { .. } => Standing::InDoubt,
    }
}

// lean-link: outcome = RTDB.Core.Outcome.withholds
pub open spec fn withholds_spec(audience: Audience, private: bool) -> bool {
    match audience {
        Audience::Operator => false,
        Audience::Client => private,
    }
}

pub open spec fn fate_of<T, E>(outcome: Outcome<T, E>) -> Option<Fate> {
    match outcome {
        Outcome::Decided(_) => None,
        Outcome::Refused(_) => Some(Fate::Refused),
        Outcome::UnknownFate { recourse, .. } => Some(Fate::Unknown { recourse }),
        Outcome::Transient(_) => Some(Fate::Transient),
    }
}

pub open spec fn cause_of<T, E>(outcome: Outcome<T, E>) -> Option<E> {
    match outcome {
        Outcome::Decided(_) => None,
        Outcome::Refused(cause) => Some(cause),
        Outcome::UnknownFate { evidence, .. } => Some(evidence),
        Outcome::Transient(cause) => Some(cause),
    }
}

}

/// The one reading of an error's effect and retry advice as a fate. Two that disagree are read as unknown.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == classify_spec(effect, retry, prior_unknown, interrupted),
))]
pub fn classify(effect: OutcomeEffect, retry: Retry, prior_unknown: bool, interrupted: bool) -> Fate {
    if prior_unknown {
        return Fate::Unknown { recourse: Recourse::Resolve };
    }
    if interrupted {
        return Fate::Unknown { recourse: Recourse::SameKey };
    }
    match (effect, retry) {
        (OutcomeEffect::MayHaveApplied, Retry::Now | Retry::Later) => Fate::Unknown { recourse: Recourse::SameKey },
        (OutcomeEffect::MayHaveApplied, Retry::Never | Retry::ResolveFirst) => Fate::Unknown { recourse: Recourse::Resolve },
        (OutcomeEffect::NotApplied, Retry::Now | Retry::Later) => Fate::Transient,
        (OutcomeEffect::NotApplied, Retry::Never) => Fate::Refused,
        (OutcomeEffect::NotApplied, Retry::ResolveFirst) => Fate::Unknown { recourse: Recourse::Resolve },
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Fate {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == turn_spec(self),
    ))]
    pub fn turn(self) -> Turn {
        match self {
            Self::Refused => Turn::Stop,
            Self::Transient => Turn::Again,
            Self::Unknown { recourse: Recourse::SameKey } => Turn::SameKey,
            Self::Unknown { recourse: Recourse::Resolve } => Turn::Stop,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Audience {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == withholds_spec(self, private),
    ))]
    pub fn withholds(self, private: bool) -> bool {
        match self {
            Self::Operator => false,
            Self::Client => private,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Standing {
    /// Marks a send before its first poll: dropping an outstanding send runs no reply handler.
    #[cfg_attr(verus_keep_ghost, verus_spec(prior => ensures
        prior == *old(self),
        *final(self) == Standing::InDoubt,
    ))]
    pub fn mark_uncertain(&mut self) -> Self {
        let prior = *self;
        *self = Self::InDoubt;
        prior
    }

    /// The standing after a send is answered, from the standing before it. A reply about this send alone cannot discharge
    /// an earlier one.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out == match fate_of(*outcome) {
            Some(fate) => standing_after(self, fate),
            None => self,
        },
    ))]
    pub fn after<T, E>(self, outcome: &Outcome<T, E>) -> Self {
        match outcome {
            Outcome::UnknownFate { .. } => Self::InDoubt,
            Outcome::Decided(_) | Outcome::Refused(_) | Outcome::Transient(_) => self,
        }
    }

    /// The error of a call that ends undecided. `mark` says that the key's outcome is unknown.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self is InDoubt ==> call_requires(mark, (error,)),
        ensures
            self is Clean ==> out == error,
            self is InDoubt ==> call_ensures(mark, (error,), out),
    ))]
    pub fn settle<E, F: Fn(E) -> E>(self, error: E, mark: F) -> E {
        match self {
            Self::Clean => error,
            Self::InDoubt => mark(error),
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, E> Outcome<T, E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            fate_of(out) == Some(fate),
            cause_of(out) == Some(cause),
    ))]
    pub fn undecided(fate: Fate, cause: E) -> Self {
        match fate {
            Fate::Refused => Self::Refused(cause),
            Fate::Unknown { recourse } => Self::UnknownFate { recourse, evidence: cause },
            Fate::Transient => Self::Transient(cause),
        }
    }

    /// Reads a reply. `fate` reads its error.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires reply matches Err(cause) ==> call_requires(fate, (&cause,)),
        ensures
            reply matches Ok(answer) ==> out == Outcome::<T, E>::Decided(answer),
            reply matches Err(cause) ==> cause_of(out) == Some(cause)
                && exists|read: Fate| #[trigger] call_ensures(fate, (&cause,), read) && fate_of(out) == Some(read),
    ))]
    pub fn of<F: Fn(&E) -> Fate>(reply: Result<T, E>, fate: F) -> Self {
        match reply {
            Ok(answer) => Self::Decided(answer),
            Err(cause) => {
                let read = fate(&cause);
                Self::undecided(read, cause)
            }
        }
    }

    /// Judges a decided answer further. `next` judges the answer alone: a second effect is a request of its own, since a
    /// refusal of it would hide that the first applied.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self matches Outcome::Decided(answer) ==> call_requires(next, (answer,)),
        ensures
            self matches Outcome::Decided(answer) ==> call_ensures(next, (answer,), out),
            fate_of(self) is Some ==> fate_of(out) == fate_of(self) && cause_of(out) == cause_of(self),
    ))]
    pub fn bind<U, F: FnOnce(T) -> Outcome<U, E>>(self, next: F) -> Outcome<U, E> {
        match self {
            Self::Decided(answer) => next(answer),
            Self::Refused(cause) => Outcome::Refused(cause),
            Self::UnknownFate { recourse, evidence } => Outcome::UnknownFate { recourse, evidence },
            Self::Transient(cause) => Outcome::Transient(cause),
        }
    }

    /// Changes the cause and never the fate.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires cause_of(self) matches Some(cause) ==> call_requires(map, (cause,)),
        ensures
            fate_of(out) == fate_of(self),
            self matches Outcome::Decided(answer) ==> out == Outcome::<T, G>::Decided(answer),
            cause_of(self) matches Some(cause) ==>
                (cause_of(out) matches Some(mapped) && call_ensures(map, (cause,), mapped)),
    ))]
    pub fn map_refusal<G, F: FnOnce(E) -> G>(self, map: F) -> Outcome<T, G> {
        match self {
            Self::Decided(answer) => Outcome::Decided(answer),
            Self::Refused(cause) => Outcome::Refused(map(cause)),
            Self::UnknownFate { recourse, evidence } => Outcome::UnknownFate { recourse, evidence: map(evidence) },
            Self::Transient(cause) => Outcome::Transient(map(cause)),
        }
    }

    /// The answer, or what the caller may do with its key and why.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self matches Outcome::Decided(answer) ==> out == Ok::<T, (Turn, E)>(answer),
            fate_of(self) matches Some(fate) ==>
                (out matches Err(next) && next.0 == turn_spec(fate) && cause_of(self) == Some(next.1)),
    ))]
    pub fn retry_boundary(self) -> Result<T, (Turn, E)> {
        match self {
            Self::Decided(answer) => Ok(answer),
            Self::Refused(cause) => Err((Fate::Refused.turn(), cause)),
            Self::UnknownFate { recourse, evidence } => Err((Fate::Unknown { recourse }.turn(), evidence)),
            Self::Transient(cause) => Err((Fate::Transient.turn(), cause)),
        }
    }

    /// Replaces a private cause that `audience` may not read. `stand_in` sees the fate alone, so two private causes of one
    /// fate are told alike.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires
            cause_of(self) matches Some(cause) ==> call_requires(private, (&cause,)),
            fate_of(self) matches Some(fate) ==> call_requires(stand_in, (fate,)),
        ensures
            fate_of(out) == fate_of(self),
            self matches Outcome::Decided(answer) ==> out == self,
            cause_of(self) matches Some(cause) ==>
                exists|hidden: bool| #[trigger] call_ensures(private, (&cause,), hidden)
                    && if withholds_spec(audience, hidden) {
                        cause_of(out) matches Some(told) && call_ensures(stand_in, (fate_of(self)->Some_0,), told)
                    } else {
                        out == self
                    },
    ))]
    pub fn redact_for_audience<P: Fn(&E) -> bool, S: FnOnce(Fate) -> E>(
        self, audience: Audience, private: P, stand_in: S,
    ) -> Self {
        let (fate, cause) = match self {
            Self::Decided(answer) => return Self::Decided(answer),
            Self::Refused(cause) => (Fate::Refused, cause),
            Self::UnknownFate { recourse, evidence } => (Fate::Unknown { recourse }, evidence),
            Self::Transient(cause) => (Fate::Transient, cause),
        };
        let hidden = private(&cause);
        let told = if audience.withholds(hidden) { stand_in(fate) } else { cause };
        Self::undecided(fate, told)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const UNKNOWN: [Fate; 2] =
        [Fate::Unknown { recourse: Recourse::SameKey }, Fate::Unknown { recourse: Recourse::Resolve }];

    #[test]
    fn an_effect_that_may_have_applied_is_never_read_as_a_refusal_or_as_transient() {
        for retry in [Retry::Never, Retry::Later, Retry::ResolveFirst, Retry::Now] {
            assert!(UNKNOWN.contains(&classify(OutcomeEffect::MayHaveApplied, retry, false, false)));
            for effect in [OutcomeEffect::NotApplied, OutcomeEffect::MayHaveApplied] {
                assert_eq!(classify(effect, retry, true, true), UNKNOWN[1]);
                assert_eq!(classify(effect, retry, false, true), UNKNOWN[0]);
            }
        }
        assert_eq!(classify(OutcomeEffect::NotApplied, Retry::Never, false, false), Fate::Refused);
        assert_eq!(classify(OutcomeEffect::NotApplied, Retry::Now, false, false), Fate::Transient);
    }

    #[test]
    fn no_combinator_changes_a_fate() {
        for fate in [Fate::Refused, Fate::Transient, UNKNOWN[0], UNKNOWN[1]] {
            let outcome = || Outcome::<u8, _>::undecided(fate, "cause");
            let turn = |outcome: Outcome<u8, &'static str>| outcome.retry_boundary().unwrap_err();
            assert_eq!(turn(outcome()), (fate.turn(), "cause"));
            assert_eq!(turn(outcome().bind(|_| Outcome::Decided(1))), (fate.turn(), "cause"));
            assert_eq!(turn(outcome().map_refusal(|_| "mapped")), (fate.turn(), "mapped"));
            assert_eq!(turn(outcome().redact_for_audience(Audience::Client, |_| true, |_| "withheld")), (fate.turn(), "withheld"));
            assert_eq!(turn(outcome().redact_for_audience(Audience::Client, |_| false, |_| "withheld")), (fate.turn(), "cause"));
            assert_eq!(turn(outcome().redact_for_audience(Audience::Operator, |_| true, |_| "withheld")), (fate.turn(), "cause"));
            let doubt = UNKNOWN.contains(&fate);
            assert_eq!(Standing::Clean.after(&outcome()) == Standing::InDoubt, doubt);
            assert_eq!(Standing::InDoubt.after(&outcome()), Standing::InDoubt);
        }
    }
}
