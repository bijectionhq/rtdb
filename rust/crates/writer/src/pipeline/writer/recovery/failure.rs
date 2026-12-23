//! What a failed append attempt lets the writer say about its batch: refused, or unknown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How a failed attempt left its batch, before the mapped anomaly or the seat's stand is read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum AttemptFailureKind {
    Unsent,
    /// Nothing of the batch was appended, and the segment takes no later append: the writer rolls.
    Expired,
    DefiniteSegmentLog,
    /// Nothing says whether the log holds the batch. A failure after the log's acknowledgement is one of these.
    Indefinite,
    /// The batch was sent and the log may hold it (`AttemptError::MayHold`).
    MayHold,
    /// The head may hold the reservation of a group that was not sent (`AttemptError::Reserving`).
    Reserving,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl AttemptFailureKind {
        /// The log may hold the batch.
        pub(super) open spec fn may_hold(self) -> bool { self is Reserving || self is Indefinite || self is MayHold }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl AttemptFailureKind {
    /// Whether the caller may be told that nothing of the batch was appended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.may_hold()))]
    pub(super) fn is_definite(self) -> bool {
        match self {
            Self::Unsent | Self::Expired | Self::DefiniteSegmentLog => true,
            Self::Indefinite | Self::MayHold | Self::Reserving => false,
        }
    }

    /// Whether the caller is answered with an unknown outcome. The kind of the error that stopped the attempt has no
    /// say: a refusal it names, pressure included, is about a later step and not about this batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.may_hold()))]
    pub(super) fn answers_unknown(self) -> bool { !self.is_definite() }
}
