//! The packets a seat still owes an answer for.
//!
//! A claim enters when a send ends without a known outcome, or when its verified reply waits behind another one. It
//! leaves only by its own observed reply. `verification/rtdb/dependencies/seat_custody` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use {vstd::prelude::*, vstd::std_specs::cmp::*};

/// Recovery may exclude an uncertain send. A verified reply already
/// committed, even while queued behind an earlier missing reply.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Retained<T> {
    Uncertain(T),
    Verified(T),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn exact<T: PartialEq>() -> bool {
    T::obeys_eq_spec() && forall|a: T, b: T| #[trigger] a.eq_spec(&b) <==> a == b
}

impl<T> Retained<T> {
    pub(super) open spec fn claim(self) -> T {
        match self {
            Self::Uncertain(claim) => claim,
            Self::Verified(claim) => claim,
        }
    }
}

/// Entry `i` is the first one of `claim`.
pub(super) open spec fn first<T>(claims: Seq<Retained<T>>, claim: T, i: int) -> bool {
    0 <= i < claims.len() && claims[i].claim() == claim
        && forall|j: int| 0 <= j < i ==> (#[trigger] claims[j]).claim() != claim
}

pub(super) open spec fn unheld<T>(claims: Seq<Retained<T>>, claim: T) -> bool {
    forall|j: int| 0 <= j < claims.len() ==> (#[trigger] claims[j]).claim() != claim
}

/// Entry `i` is the first verified one of `claim`.
pub(super) open spec fn acknowledged<T>(claims: Seq<Retained<T>>, claim: T, i: int) -> bool {
    0 <= i < claims.len() && claims[i] == Retained::Verified(claim)
        && forall|j: int| 0 <= j < i ==> #[trigger] claims[j] != Retained::Verified(claim)
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<T: Copy + PartialEq> Retained<T> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.claim()))]
    pub(super) fn expectation(self) -> T {
        match self {
            Self::Uncertain(claim) | Self::Verified(claim) => claim,
        }
    }

    /// A snapshot and a delayed completion can name the same obligation.
    /// Keep its original place and the strongest evidence for that exact packet.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires exact::<T>(),
        ensures
            unheld(old(claims)@, self.claim()) ==> final(claims)@ == old(claims)@.push(self),
            forall|i: int| #[trigger] first(old(claims)@, self.claim(), i) ==> final(claims)@ ==
                if self is Verified { old(claims)@.update(i, self) } else { old(claims)@ },
    ))]
    pub(super) fn retain(self, claims: &mut Vec<Self>) {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                exact::<T>(), at <= claims.len(), claims@ == old(claims)@,
                forall|j: int| 0 <= j < at ==> (#[trigger] claims@[j]).claim() != self.claim(),
            decreases claims.len() - at,
        ))]
        while at < claims.len() {
            let held = claims[at];
            if held.expectation() == self.expectation() {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(first(old(claims)@, self.claim(), at as int));
                    assert forall|i: int| #[trigger] first(old(claims)@, self.claim(), i) implies i == at by {
                        if at < i { assert(old(claims)@[at as int].claim() != self.claim()); }
                        if i < at { assert(old(claims)@[i].claim() != self.claim()); }
                    }
                }
                if let Self::Verified(_) = self {
                    claims[at] = self;
                }
                return;
            }
            at += 1;
        }
        claims.push(self);
    }

    /// Ends the obligation of `claim` once its verified reply was observed. An uncertain entry stays.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires exact::<T>(),
        ensures
            forall|i: int| #[trigger] acknowledged(old(claims)@, claim, i)
                ==> final(claims)@ == old(claims)@.remove(i),
            (forall|j: int| 0 <= j < old(claims)@.len() ==> #[trigger] old(claims)@[j] != Self::Verified(claim))
                ==> final(claims)@ == old(claims)@,
    ))]
    pub(super) fn discharge(claims: &mut Vec<Self>, claim: T) {
        let mut at = 0;
        #[cfg_attr(verus_keep_ghost, verus_spec(
            invariant
                exact::<T>(), at <= claims.len(), claims@ == old(claims)@,
                forall|j: int| 0 <= j < at ==> #[trigger] claims@[j] != Self::Verified(claim),
            decreases claims.len() - at,
        ))]
        while at < claims.len() {
            let held = claims[at];
            let observed = match held {
                Self::Verified(held) => held == claim,
                Self::Uncertain(_) => false,
            };
            if observed {
                #[cfg(verus_keep_ghost)]
                proof! {
                    assert(acknowledged(old(claims)@, claim, at as int));
                    assert forall|i: int| #[trigger] acknowledged(old(claims)@, claim, i) implies i == at by {
                        if at < i { assert(old(claims)@[at as int] != Self::Verified(claim)); }
                        if i < at { assert(old(claims)@[i] != Self::Verified(claim)); }
                    }
                }
                claims.remove(at);
                return;
            }
            at += 1;
        }
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::Retained::{self, Uncertain, Verified};

    #[test]
    fn a_verified_reply_outlives_a_later_doubt_and_only_its_own_reply_ends_it() {
        let mut claims = Vec::new();
        for entry in [Uncertain(1), Uncertain(2), Verified(1), Uncertain(1)] { entry.retain(&mut claims); }
        assert_eq!(claims, [Verified(1), Uncertain(2)]);
        Retained::discharge(&mut claims, 2);
        assert_eq!(claims, [Verified(1), Uncertain(2)], "an uncertain packet still owes its answer");
        Retained::discharge(&mut claims, 1);
        assert_eq!(claims, [Uncertain(2)]);
    }
}
