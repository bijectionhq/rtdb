//! The held prefix of a sent batch and what stopped the rest.
//!
//! The replies of a batch are read in the order of its groups. [`landing`] says what each one changes, and [`Landed`]
//! carries it out: a group that a quorum holds is never lost and never told as refused, and nothing joins the prefix
//! behind a hole. `verification/rtdb/dependencies/landed_batch` mounts this file.

#![allow(unexpected_cfgs)]

use logkeeper_contract::Lsn;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
use super::landing::{follows, one_more, stands};
use super::landing::{self, Reply, Stage, Step};

/// How a sent batch failed (Logkeeper API-v1 §5.2, §5.4).
#[cfg_attr(not(verus_keep_ghost), derive(Clone, Debug, PartialEq, Eq))]
pub enum Failure<E> {
    /// No member holds any of the batch: its positions may be claimed again, from its first, once the writer takes
    /// them (after a failure nothing of which was sent, the writer's claim position rewound there).
    Definite(E),
    /// Some of the batch may be held, or part of it committed: only the writer's reseal settles it, at the recovered
    /// end. An equivocation or unverified acknowledgement is always this.
    Unknown(E),
}

/// Contiguous sequence of origin-bound verified groups starting at the batch's first position.
/// Keep the common single verified group inline until observation.
pub(super) struct Prefix<G> {
    pub(super) prefix: Vec<G>,
    pub(super) last: Option<G>,
    // Index of the reply whose validated links reach furthest in this segment.
    pub(super) covering: usize,
}

/// Exact classification of why a batch stopped before completing every physical group.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum StoppedCause {
    /// A trailing group returned an unknown, rejected, wrong-end, or verified-after-refusal outcome
    /// behind a definite initial refusal (mixed outcome — never safe to resend).
    MixedAfterInitialRefusal,
    /// A later group failed definitely after an earlier verified prefix already landed.
    DefiniteAfterPrefix,
    /// A group failed with an unknown, equivocated, or verification-rejected outcome.
    UncertainSuffix,
    /// No append quorum confirmed the physical group.
    AppendUnconfirmed,
    RegisterUnconfirmed,
    KeeperActUnconfirmed,
    EndMismatch { expected: Lsn, actual: Lsn },
    /// A later verified group arrived out of position order or from a mismatched seat origin.
    DiscontiguousReply,
}

/// Sealed state machine separating a batch's contiguous verified prefix from any stopped suffix.
///
/// Once `Landed` leaves [`Self::Open`], no later verified group can enter the verified prefix,
/// making hole-filling across an unresolved group structurally unrepresentable.
pub(super) enum Landed<G, E> {
    Open {
        next_at: Lsn,
        prefix: Prefix<G>,
    },
    DefiniteInitialRefusal {
        error: E,
    },
    Stopped {
        prefix: Prefix<G>,
        cause: StoppedCause,
        error: E,
    },
}

#[cfg(verus_keep_ghost)]
verus! {

impl<G, E> Landed<G, E> {
    pub(super) open spec fn at(self) -> Stage {
        match self {
            Self::Open { prefix, .. } => Stage::Open { empty: prefix.last is None },
            Self::DefiniteInitialRefusal { .. } => Stage::Refused,
            Self::Stopped { .. } => Stage::Stopped,
        }
    }

    /// The groups that a quorum is known to hold.
    pub(super) open spec fn held(self) -> Option<Prefix<G>> {
        match self {
            Self::Open { prefix, .. } => Some(prefix),
            Self::Stopped { prefix, .. } => Some(prefix),
            Self::DefiniteInitialRefusal { .. } => None,
        }
    }

    /// `after` is this batch once `reply`, which extends no prefix, was read with `error`.
    pub(super) open spec fn settles(self, reply: Reply, error: E, after: Self) -> bool {
        &&& after.at() == follows(self.at(), reply)
        &&& self.held() is Some && after.held() is Some ==> after.held() == self.held()
        &&& after.held() is None && self.held() is Some ==> self.held().unwrap().last is None && reply is Refused
        &&& self.held() is None && after.held() is Some ==> after.held().unwrap().last is None
        &&& (after == self || match after {
            Self::Open { .. } => false,
            Self::DefiniteInitialRefusal { error: told } => told == error,
            Self::Stopped { error: told, .. } => told == error,
        })
    }
}

/// Every stage is the one that some replies lead to.
proof fn reached(stage: Stage) -> (replies: Seq<Reply>)
    ensures stands(replies) == stage,
{
    match stage {
        Stage::Open { empty: true } => Seq::empty(),
        Stage::Open { empty: false } => {
            let one = seq![Reply::Held];
            assert(one[0] == Reply::Held);
            one
        }
        Stage::Refused => {
            let one = seq![Reply::Refused];
            assert(one[0] == Reply::Refused);
            one
        }
        Stage::Stopped => {
            let one = seq![Reply::Unknown];
            assert(one[0] == Reply::Unknown);
            one
        }
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<E> Failure<E> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures self == Self::Definite(out) || self == Self::Unknown(out),
    ))]
    pub fn into_error(self) -> E {
        match self {
            Self::Definite(error) | Self::Unknown(error) => error,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<G> Prefix<G> {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out.last is None, out.prefix@.len() == 0, out.covering == 0))]
    pub(super) fn empty() -> Self { Self { prefix: Vec::new(), last: None, covering: 0 } }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.last is None)))]
    pub(super) fn is_empty(&self) -> bool { self.last.is_none() }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl<G, E> Landed<G, E> {
    /// A batch whose first group starts at `first_at`, before any reply.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out matches Self::Open { next_at, .. } && next_at == first_at,
            out.at() == (Stage::Open { empty: true }),
    ))]
    pub(super) fn open(first_at: Lsn) -> Self {
        Self::Open { next_at: first_at, prefix: Prefix::empty() }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.at() is Refused)))]
    pub(super) fn is_definite_initial_refusal(&self) -> bool {
        matches!(self, Self::DefiniteInitialRefusal { .. })
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.at()))]
    pub(super) fn stage(&self) -> Stage {
        match self {
            Self::Open { prefix, .. } => Stage::Open { empty: prefix.is_empty() },
            Self::DefiniteInitialRefusal { .. } => Stage::Refused,
            Self::Stopped { .. } => Stage::Stopped,
        }
    }

    /// Settles a reply that extends no prefix. `cause` says why the batch stops, if this reply is the one that stops it.
    #[cfg_attr(verus_keep_ghost, verus_spec(
        requires !(old(self).at() is Open && reply is Held),
        ensures old(self).settles(reply, error, *final(self)),
    ))]
    pub(super) fn settle(&mut self, reply: Reply, cause: StoppedCause, error: E) {
        let step = landing::settle(self.stage(), reply);
        #[cfg(verus_keep_ghost)]
        proof! {
            let replies = reached(old(self).at());
            one_more(replies, reply);
            assert(landing::after(old(self).at(), step) == follows(old(self).at(), reply));
        }
        let cause = match step {
            Step::Extend | Step::Keep => return,
            Step::Refuse => {
                *self = Self::DefiniteInitialRefusal { error };
                return;
            }
            Step::Stop => cause,
            Step::StopBehindHeld => StoppedCause::DefiniteAfterPrefix,
            Step::StopMixed => StoppedCause::MixedAfterInitialRefusal,
        };
        let mut before = Self::open(Lsn(0));
        std::mem::swap(self, &mut before);
        let prefix = match before {
            Self::Open { prefix, .. } | Self::Stopped { prefix, .. } => prefix,
            Self::DefiniteInitialRefusal { .. } => Prefix::empty(),
        };
        *self = Self::Stopped { prefix, cause, error };
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(
        ensures match failure {
            Failure::Definite(error) => old(self).settles(Reply::Refused, error, *final(self)),
            Failure::Unknown(error) => old(self).settles(Reply::Unknown, error, *final(self)),
        },
    ))]
    pub(super) fn fail(&mut self, failure: Failure<E>, cause: StoppedCause) {
        match failure {
            Failure::Definite(error) => self.settle(Reply::Refused, cause, error),
            Failure::Unknown(error) => self.settle(Reply::Unknown, cause, error),
        }
    }
}
