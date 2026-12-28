//! The policy of a refusal, including what was known about the write when it ended.

use super::{Anomaly, Key, kind::{AnomalyCategory, BusyKind, IncorrectKind, Kind, LimitKind}, reading, same_kind::same_kind};
#[cfg(verus_keep_ghost)]
use super::same_kind::one_kind;
use crate::{ending::{Stop, StopReason, WriteState}, outcome::{Fate, OutcomeEffect, Retry}};
use std::time::Duration;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    /// Sets the diagnosed minimum delay floor for a `Retry::Later` retrier.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.diagnostics.retry_after_spec() == Some(retry_after),
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn with_retry_after(mut self, retry_after: Duration) -> Self {
        self.diagnostics.set_retry_after(retry_after);
        self
    }

    /// Match an unqualified refusal exactly. A detail is distinct even when its policy is identical.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == (self.code.detail is None && one_kind(self.kind, *kind)),
    ))]
    pub fn is(&self, kind: &Kind) -> bool { self.code.detail.is_none() && same_kind(&self.kind, kind) }

    /// Whether a memory budget had no room ([`Kind::is_memory_exhausted`]).
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self.kind == Kind::Busy(BusyKind::ResourceExhausted))))]
    pub fn is_memory_exhausted(&self) -> bool { self.kind.is_memory_exhausted() }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self.kind is Incorrect ==> out is Incorrect, self.kind is Unsupported ==> out is Unsupported,
        self.kind is NotFound || self.kind.left() ==> out is NotFound, self.kind is Forbidden ==> out is Forbidden,
        self.kind is Conflict ==> out is Conflict, self.kind is Busy ==> out is Busy,
        self.kind is Unavailable || (self.kind is Route && !self.kind.left()) ==> out is Unavailable,
        self.kind is Interrupted ==> out is Interrupted, self.kind is Fault ==> out is Fault,
    ))]
    pub fn category(&self) -> AnomalyCategory {
        self.kind.category()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is ResolveFirst <==> self.is_doubted() || self.kind.only_a_receipt_settles(),
        !self.is_doubted() && self.kind is Busy ==> out is Later || out is Now,
        !self.is_doubted() && (self.kind is Incorrect || self.kind is Unsupported || self.kind is NotFound
            || self.kind is Forbidden || self.kind is Fault) ==> out is Never,
    ))]
    pub fn retry(&self) -> Retry {
        self.kind.retry_under(self.prior_use_unknown())
    }

    /// The end of a call that `stop` ended while its write stood at `write`. `told` gives the front end's words.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires forall|reason: StopReason| #[trigger] call_requires(told, (reason,)),
        ensures
            write is MaybeHeld || write is Committed ==> out.is_doubted() && out.leaves_open(),
            exists|reason: StopReason, said: Anomaly| {
                &&& #[trigger] call_ensures(told, (reason,), said)
                &&& reason == match stop {
                    Stop::StatementTime => StopReason::StatementTimeout,
                    Stop::CallDeadline => StopReason::DeadlineExceeded,
                    Stop::Cancel | Stop::NodeStop => StopReason::Cancelled,
                }
                &&& out.kind == said.kind && out.code == said.code && out.message == said.message && out.context == said.context
                &&& out.is_doubted() == (said.is_doubted() || write is MaybeHeld || write is Committed)
            },
    ))]
    pub fn stopped(stop: Stop, write: WriteState, told: impl FnOnce(StopReason) -> Self) -> Self {
        let (error, effect): (Self, OutcomeEffect) = reading::told_end(stop, write, told);
        error.with_effect(effect)
    }

    /// The error as the end of a call whose write stood at `write`: it keeps its reason.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_doubted() == (self.is_doubted() || write is MaybeHeld || write is Committed),
        write is MaybeHeld || write is Committed ==> out.leaves_open(),
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    pub fn with_write(self, write: WriteState) -> Self {
        self.with_effect(write.effect())
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Anomaly {
    /// Raises the effect to `effect`, and never lowers it.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.is_doubted() == (self.is_doubted() || effect is MayHaveApplied),
        effect is MayHaveApplied ==> out.leaves_open(),
        out.kind == self.kind, out.code == self.code, out.message == self.message, out.context == self.context,
    ))]
    fn with_effect(self, effect: OutcomeEffect) -> Self {
        let doubt = reading::doubt_after(self.prior_use_unknown(), effect);
        self.with_key(Key::after(doubt))
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.diagnostics.retry_after_spec()))]
    pub fn retry_after(&self) -> Option<Duration> {
        self.diagnostics.retry_after()
    }

    /// What the error says of its request, where it ended the request.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Unknown <==> self.is_doubted() || self.kind.may_have_applied(),
        self.is_doubted() || self.kind.only_a_receipt_settles() ==> out == (Fate::Unknown { recourse: crate::outcome::Recourse::Resolve }),
    ))]
    pub fn fate(&self) -> Fate {
        self.kind.fate_under(self.prior_use_unknown())
    }

    /// What the error says of a request that was sent, as the reply to it. A cancellation or a deadline that the other
    /// side reports does not say whether it had already handed the request on.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Unknown <==> self.is_doubted() || reading::waiting_ended(self.kind) || self.kind.may_have_applied(),
        self.is_doubted() ==> out == (Fate::Unknown { recourse: crate::outcome::Recourse::Resolve }),
        !self.is_doubted() && reading::waiting_ended(self.kind) ==> out == (Fate::Unknown { recourse: crate::outcome::Recourse::SameKey }),
    ))]
    pub fn fate_after_send(&self) -> Fate {
        self.kind.fate_of_reply(self.prior_use_unknown())
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == match self.kind {
            Kind::Incorrect(IncorrectKind::LimitExceeded(limit)) => Some(limit),
            Kind::Busy(BusyKind::ResourceExhausted) => Some(LimitKind::MemoryBudget),
            _ => None,
        },
    ))]
    pub fn limit(&self) -> Option<LimitKind> {
        self.kind.limit()
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reading::blames_request(self.kind)))]
    pub fn is_caller_error(&self) -> bool { self.kind.is_caller_error() }
}
