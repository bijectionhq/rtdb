//! What a failed append attempt lets the writer say about its batch: refused, or unknown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{ending::WriteState, outcome::OutcomeEffect};

use super::RecoveryCause;

/// How a failed attempt left its batch, before the mapped anomaly or the seat's stand is read.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub(super) enum AttemptFailureKind {
    Unsent,
    /// Nothing of the batch was appended, and the segment takes no later append: the writer rolls.
    Expired,
    /// The log holds none of the batch, and the writer recovers before it goes on.
    Absent,
    /// A failure after the log's acknowledgement, or one that nothing settles.
    Indefinite,
    /// The batch was sent and the log may hold it (`AttemptError::MayHold`).
    MayHold,
    /// The head may hold the reservation of a group that was not sent (`AttemptError::Reserving`).
    Reserving,
}

/// Snapshot of seat and phase flags consulted when classifying a write failure.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, Default, PartialEq, Eq))]
pub(super) struct LocalResetContext {
    pub(super) has_prefix: bool,
    pub(super) has_seat: bool,
    pub(super) fence_seen: bool,
    pub(super) unknown_seen: bool,
    pub(super) serving_at_prefix: bool,
    pub(super) has_quota: bool,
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
    /// How far the batch came. Its effect is what the caller is told. The kind of the error that stopped the attempt has
    /// no say: a refusal it names, pressure included, is about a later step and not about this batch.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is MaybeHeld <==> self.may_hold(),
        out is NotSent <==> !self.may_hold(),
    ))]
    pub(super) fn write_state(self) -> WriteState {
        match self {
            Self::Unsent | Self::Expired | Self::Absent => WriteState::NotSent,
            Self::Indefinite | Self::MayHold | Self::Reserving => WriteState::MaybeHeld,
        }
    }

    /// Whether the caller may be told that nothing of the batch was appended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.may_hold()))]
    pub(super) fn is_definite(self) -> bool { matches!(self.write_state().effect(), OutcomeEffect::NotApplied) }

    /// Whether the writer drops the batch and goes on without a recovery. Only a batch that was never sent allows that, and
    /// only while nothing else on the seat is unknown or fenced and the writer serves at its prefix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self is Unsent && ctx.has_prefix && ctx.has_seat && ctx.serving_at_prefix && !ctx.fence_seen && !ctx.unknown_seen),
        out ==> !self.may_hold(),
    ))]
    pub(super) fn resets_locally(self, ctx: LocalResetContext) -> bool {
        matches!(self, Self::Unsent)
            && ctx.has_prefix && ctx.has_seat && ctx.serving_at_prefix && !ctx.fence_seen && !ctx.unknown_seen
    }

    /// Why the writer recovers after this failure. A reservation that may stand on the head has its own cause.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Reservation <==> self is Reserving,
        out is Expired <==> self is Expired,
    ))]
    pub(super) fn recovery_cause(self) -> RecoveryCause {
        match self {
            Self::Expired => RecoveryCause::Expired,
            Self::Reserving => RecoveryCause::Reservation,
            Self::Unsent | Self::Absent | Self::Indefinite | Self::MayHold => RecoveryCause::Other,
        }
    }
}
