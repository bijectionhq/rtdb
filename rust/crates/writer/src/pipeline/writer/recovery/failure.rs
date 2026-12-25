//! What a failed append attempt lets the writer say about its batch: refused, or unknown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{ending::WriteState, outcome::OutcomeEffect};

use super::RecoveryCause;

/// How a failed attempt left its batch, before the mapped anomaly or the seat's stand is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, Default, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct LocalResetContext {
    pub(super) has_prefix: bool,
    pub(super) has_seat: bool,
    pub(super) fence_seen: bool,
    pub(super) unknown_seen: bool,
    pub(super) serving_at_prefix: bool,
    pub(super) has_quota: bool,
}

/// The refusals that decide what becomes of the writer. Every other error is `Other`.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RefusalKind {
    Quarantined,
    FlushPressure,
    LogFull,
    Other,
}

/// What becomes of the writer after a failed write attempt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RecoveryDispositionKind {
    WithdrawQuarantined,
    LocalReset,
    Recover(RecoveryCause),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct FailureDisposition {
    pub(super) kind: RecoveryDispositionKind,
    pub(super) note_flush_pressure: bool,
    /// How far the batch came: its effect is what the caller is told.
    pub(super) write: WriteState,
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

    /// What becomes of the writer, and whether the flush hears that the log is short of room. A quarantine ends the writer
    /// only where the log holds none of the batch. A batch that it may hold is settled first.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind is WithdrawQuarantined <==> (refusal is Quarantined && !self.may_hold()),
        out.kind is LocalReset ==> self is Unsent && !ctx.fence_seen && !ctx.unknown_seen,
        self is Reserving ==> out.kind == RecoveryDispositionKind::Recover(RecoveryCause::Reservation),
        out.note_flush_pressure == (refusal is FlushPressure || (refusal is LogFull && ctx.has_quota)),
        out.write is MaybeHeld <==> self.may_hold(),
        out.write is NotSent <==> !self.may_hold(),
    ))]
    pub(super) fn disposition(self, refusal: RefusalKind, ctx: LocalResetContext) -> FailureDisposition {
        let kind = if self.is_definite() && matches!(refusal, RefusalKind::Quarantined) {
            RecoveryDispositionKind::WithdrawQuarantined
        } else if self.resets_locally(ctx) {
            RecoveryDispositionKind::LocalReset
        } else {
            RecoveryDispositionKind::Recover(self.recovery_cause())
        };
        let note_flush_pressure = match refusal {
            RefusalKind::FlushPressure => true,
            RefusalKind::LogFull => ctx.has_quota,
            RefusalKind::Quarantined | RefusalKind::Other => false,
        };
        FailureDisposition { kind, note_flush_pressure, write: self.write_state() }
    }

    /// Why the writer recovers after its local reset was tried, or `None` when it resumed. Only a writer serving at its
    /// prefix resets, so one that resumed goes on under the token it already serves with, and a reset forms none.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is None <==> resumed))]
    pub(super) fn cause_after_resume(self, resumed: bool) -> Option<RecoveryCause> {
        if resumed { None } else { Some(self.recovery_cause()) }
    }
}
