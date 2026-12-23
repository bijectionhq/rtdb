//! How a call ends that something stopped before its answer.
//!
//! [`ended`] is the one place that decides what such a call is told. What stopped it gives the reason, and how far its
//! write had come gives the effect, so a client that may have written is never told that it did not.
//!
//! `verification/verus/outcome` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::outcome::OutcomeEffect;

/// What stopped a call.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Stop {
    /// The time of its statement ran out (`statement_timeout`).
    StatementTime,
    /// The deadline that its caller stated passed.
    CallDeadline,
    /// Its caller cancelled it or went away.
    Cancel,
    /// The node stops, or closed the session.
    NodeStop,
}

/// How far the write of a call has come.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum WriteState {
    /// The call writes nothing.
    Reads,
    /// Nothing was handed to a writer.
    NotSent,
    /// A writer may hold it.
    MaybeHeld,
    /// All of it or a part has committed.
    Committed,
}

/// Why a stopped call ended, as its client reads it.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum StopReason {
    StatementTimeout,
    DeadlineExceeded,
    Cancelled,
}

/// What a stopped call is told.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub struct Ending {
    pub reason: StopReason,
    pub effect: OutcomeEffect,
}

impl WriteState {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is NotApplied <==> (self is Reads || self is NotSent),
            out is MayHaveApplied <==> (self is MaybeHeld || self is Committed),
    ))]
    pub fn effect(self) -> OutcomeEffect {
        match self {
            Self::Reads | Self::NotSent => OutcomeEffect::NotApplied,
            Self::MaybeHeld | Self::Committed => OutcomeEffect::MayHaveApplied,
        }
    }
}

/// What a call is told that `stop` ended while its write stood at `write`.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out.reason is StatementTimeout <==> stop is StatementTime,
        out.reason is DeadlineExceeded <==> stop is CallDeadline,
        out.reason is Cancelled <==> (stop is Cancel || stop is NodeStop),
        out.effect is MayHaveApplied <==> (write is MaybeHeld || write is Committed),
))]
pub fn ended(stop: Stop, write: WriteState) -> Ending {
    let reason = match stop {
        Stop::StatementTime => StopReason::StatementTimeout,
        Stop::CallDeadline => StopReason::DeadlineExceeded,
        Stop::Cancel | Stop::NodeStop => StopReason::Cancelled,
    };
    Ending { reason, effect: write.effect() }
}

#[cfg(test)]
mod tests {
    use super::*;

    const STOPS: [Stop; 4] = [Stop::StatementTime, Stop::CallDeadline, Stop::Cancel, Stop::NodeStop];

    #[test]
    fn a_stopped_call_says_not_applied_only_while_no_writer_can_hold_its_write() {
        for stop in STOPS {
            for write in [WriteState::Reads, WriteState::NotSent] {
                assert_eq!(ended(stop, write).effect, OutcomeEffect::NotApplied);
            }
            for write in [WriteState::MaybeHeld, WriteState::Committed] {
                assert_eq!(ended(stop, write).effect, OutcomeEffect::MayHaveApplied);
                assert_eq!(ended(stop, write).reason, ended(stop, WriteState::Reads).reason);
            }
        }
    }
}
