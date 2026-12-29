//! What a failed append attempt lets the writer say about its batch: refused, or unknown.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_value::{ending::WriteState, outcome::OutcomeEffect};

/// How a failed attempt left its batch, before the mapped anomaly or the seat's stand is read.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum AttemptFailureKind {
    Unsent,
    /// The log holds none of the batch, and the writer recovers before it goes on.
    Absent,
    /// A failure after the log's acknowledgement, or one that nothing settles.
    Indefinite,
    /// The batch was sent and the log may hold it (`AttemptError::MayHold`).
    MayHold,
}

/// Snapshot of seat and phase flags consulted when classifying a write failure.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) struct LocalResetContext {
    pub(super) has_prefix: bool,
    pub(super) has_seat: bool,
    /// The seat takes no more appends.
    pub(super) closed: bool,
    /// The log may hold a batch that the writer was told nothing of.
    pub(super) in_doubt: bool,
    pub(super) serving_at_prefix: bool,
}

#[allow(clippy::derivable_impls, reason = "Verus needs the initial seat and prefix observations.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for LocalResetContext {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        !out.has_prefix, !out.has_seat, !out.closed, !out.in_doubt, !out.serving_at_prefix,
    ))]
    fn default() -> Self {
        Self { has_prefix: false, has_seat: false, closed: false, in_doubt: false, serving_at_prefix: false }
    }
}

/// Whether the refusal says that the log is short of room.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RefusalKind {
    LogPressure,
    Other,
}

/// What becomes of the writer after a failed write attempt.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum RecoveryDispositionKind {
    LocalReset,
    Recover,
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
        pub(super) open spec fn may_hold(self) -> bool { self is Indefinite || self is MayHold }

        pub(super) open spec fn can_reset(self, ctx: LocalResetContext) -> bool {
            self is Unsent && ctx.has_prefix && ctx.has_seat && ctx.serving_at_prefix && !ctx.closed && !ctx.in_doubt
        }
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
            Self::Unsent | Self::Absent => WriteState::NotSent,
            Self::Indefinite | Self::MayHold => WriteState::MaybeHeld,
        }
    }

    /// Whether the caller may be told that nothing of the batch was appended.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == !self.may_hold()))]
    pub(super) fn is_definite(self) -> bool { matches!(self.write_state().effect(), OutcomeEffect::NotApplied) }

    /// Whether the writer drops the batch and goes on without a recovery. Only a batch that was never sent allows that, and
    /// only while nothing else on the seat is unknown or closed and the writer serves at its prefix.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == self.can_reset(ctx),
        out ==> !self.may_hold(),
    ))]
    pub(super) fn resets_locally(self, ctx: LocalResetContext) -> bool {
        matches!(self, Self::Unsent)
            && ctx.has_prefix && ctx.has_seat && ctx.serving_at_prefix && !ctx.closed && !ctx.in_doubt
    }

    /// What becomes of the writer, and whether the flush hears that the log is short of room.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.kind is LocalReset <==> self.can_reset(ctx),
        out.note_flush_pressure == (refusal is LogPressure),
        out.write is MaybeHeld <==> self.may_hold(),
        out.write is NotSent <==> !self.may_hold(),
    ))]
    pub(super) fn disposition(self, refusal: RefusalKind, ctx: LocalResetContext) -> FailureDisposition {
        let kind = if self.resets_locally(ctx) { RecoveryDispositionKind::LocalReset } else { RecoveryDispositionKind::Recover };
        FailureDisposition { kind, note_flush_pressure: matches!(refusal, RefusalKind::LogPressure), write: self.write_state() }
    }
}
