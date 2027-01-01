//! A recorded decision together with the body its frame carries.
//!
//! A frame header names the decision and the body records it. Both are taken from the one decision held here, so an append
//! cannot sign one decision over the body of another. A change to the decision makes a new value with a new body. The
//! Verus area `header_commitment` proves it.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The decision `T`, and its body `B` or the parts `D` its body is still to be encoded from.
pub(super) struct Decided<T, D, B> {
    decision: T,
    body: Body<D, B>,
}

enum Body<D, B> {
    Deferred(D),
    Encoded(B),
    /// The body went into its frame.
    Sealed,
}

#[cfg(verus_keep_ghost)]
verus! {

impl<T, D, B> Decided<T, D, B> {
    pub(super) closed spec fn decision(&self) -> T { self.decision }

    /// The encoded body, while it is still here.
    pub(super) closed spec fn body(&self) -> Option<B> {
        match self.body { Body::Encoded(body) => Some(body), _ => None }
    }

    pub(super) closed spec fn deferred(&self) -> Option<D> {
        match self.body { Body::Deferred(parts) => Some(parts), _ => None }
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T, D, B> Decided<T, D, B> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures out.decision() == decision, out.deferred() == Some(parts), out.body() is None,
    ))]
    pub(super) fn later(decision: T, parts: D) -> Self { Self { decision, body: Body::Deferred(parts) } }

    /// The decision with the body `encode` makes of that same decision.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(encode, (&decision,)),
        ensures match out {
            Ok(decided) => decided.decision() == decision && decided.body() is Some && decided.deferred() is None
                && call_ensures(encode, (&decision,), Ok(decided.body().unwrap())),
            Err(error) => call_ensures(encode, (&decision,), Err(error)),
        },
    ))]
    pub(super) fn encoded<E, Encode: FnOnce(&T) -> Result<B, E>>(decision: T, encode: Encode) -> Result<Self, E> {
        match encode(&decision) {
            Ok(body) => Ok(Self { decision, body: Body::Encoded(body) }),
            Err(error) => Err(error),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures *out == self.decision()))]
    pub(super) fn of(&self) -> &T { &self.decision }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.deferred() is Some)))]
    pub(super) fn is_deferred(&self) -> bool {
        matches!(&self.body, Body::Deferred(_))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures match out { Some(body) => self.body() == Some(*body), None => self.body() is None },
    ))]
    pub(super) fn current(&self) -> Option<&B> {
        match &self.body { Body::Encoded(body) => Some(body), _ => None }
    }

    /// Encodes a deferred body from the held decision. A body already encoded stays as it is.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires self.deferred() matches Some(parts) ==> call_requires(encode, (&self.decision(), &parts)),
        ensures match out {
            Ok(next) => next.decision() == self.decision() && next.deferred() is None && match self.deferred() {
                Some(parts) => next.body() is Some
                    && call_ensures(encode, (&self.decision(), &parts), Ok(next.body().unwrap())),
                None => next.body() == self.body(),
            },
            Err(error) => self.deferred() matches Some(parts)
                && call_ensures(encode, (&self.decision(), &parts), Err(error)),
        },
    ))]
    pub(super) fn materialized<E, Encode: FnOnce(&T, &D) -> Result<B, E>>(self, encode: Encode) -> Result<Self, E> {
        let Self { decision, body } = self;
        match body {
            Body::Deferred(parts) => match encode(&decision, &parts) {
                Ok(body) => Ok(Self { decision, body: Body::Encoded(body) }),
                Err(error) => Err(error),
            },
            body => Ok(Self { decision, body }),
        }
    }

    /// Gives out the body once, with what `state` says of the decision it records.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires call_requires(state, (&self.decision(),)),
        ensures
            out.1.decision() == self.decision(),
            out.1.body() is None,
            match out.0 {
                Some((stated, body)) => self.body() == Some(body) && call_ensures(state, (&self.decision(),), stated),
                None => self.body() is None && out.1 == self,
            },
    ))]
    #[allow(clippy::type_complexity)]
    pub(super) fn seal<F, E, State: FnOnce(&T) -> Result<F, E>>(self, state: State) -> (Option<(Result<F, E>, B)>, Self) {
        let Self { decision, body } = self;
        match body {
            Body::Encoded(body) => {
                let stated = state(&decision);
                (Some((stated, body)), Self { decision, body: Body::Sealed })
            }
            body => (None, Self { decision, body }),
        }
    }
}
