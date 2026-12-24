//! How a call ends that something stopped before its answer.
//!
//! [`ended`] is the one place that decides what such a call is told. What stopped it gives the reason, and how far its
//! write had come gives the effect, so a client that may have written is never told that it did not.
//!
//! `verification/verus/{outcome,seat_recovery,burst_step,retained_watch_ack}` mount this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use crate::outcome::OutcomeEffect;

/// What stopped a call.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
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
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: write_told
pub enum WriteState {
    /// The call writes nothing.
    Reads,
    /// No writer holds it, and none will: nothing was handed over, or all of it was refused for certain. A lost reply or
    /// a timeout is no refusal.
    NotSent,
    /// A writer may hold it.
    MaybeHeld,
    /// All of it or a part has committed.
    Committed,
}

/// Why a stopped call ended, as its client reads it.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum StopReason {
    StatementTimeout,
    DeadlineExceeded,
    Cancelled,
}

/// What a stopped call is told.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Ending {
    pub reason: StopReason,
    pub effect: OutcomeEffect,
}

/// When a call ends if nothing else ends it: which limit, and how long after its arrival.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Limit {
    pub stop: Stop,
    pub after_ns: u64,
}

#[cfg(verus_keep_ghost)]
verus! {

/// The states that are told as `NotApplied`. What the word is worth in the log is `RTDB.System.NotTaken`.
// lean-link: write_told = RTDB.Core.WriteTold.toldNotApplied
pub open spec fn told_not_applied(write: WriteState) -> bool {
    write is Reads || write is NotSent
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl WriteState {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out is NotApplied <==> told_not_applied(self),
            out is MayHaveApplied <==> !told_not_applied(self),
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

/// The limit that ends a call first. Both count from its arrival, `None` is no limit, and the caller's own deadline is
/// named where they are equal.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is None <==> (statement_ns is None && call_ns is None),
        out matches Some(limit) ==> {
            &&& statement_ns matches Some(statement) ==> limit.after_ns <= statement
            &&& call_ns matches Some(call) ==> limit.after_ns <= call
            &&& limit.stop is StatementTime || limit.stop is CallDeadline
            &&& limit.stop is StatementTime ==> statement_ns == Some(limit.after_ns) && call_ns != Some(limit.after_ns)
            &&& limit.stop is CallDeadline ==> call_ns == Some(limit.after_ns)
        },
))]
pub fn first_limit(statement_ns: Option<u64>, call_ns: Option<u64>) -> Option<Limit> {
    match (statement_ns, call_ns) {
        (None, None) => None,
        (Some(after_ns), None) => Some(Limit { stop: Stop::StatementTime, after_ns }),
        (None, Some(after_ns)) => Some(Limit { stop: Stop::CallDeadline, after_ns }),
        (Some(statement), Some(call)) => {
            if statement < call {
                Some(Limit { stop: Stop::StatementTime, after_ns: statement })
            } else {
                Some(Limit { stop: Stop::CallDeadline, after_ns: call })
            }
        }
    }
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

    #[test]
    fn the_shorter_limit_ends_a_call() {
        assert_eq!(first_limit(None, None), None);
        assert_eq!(first_limit(Some(5), None), Some(Limit { stop: Stop::StatementTime, after_ns: 5 }));
        assert_eq!(first_limit(Some(5), Some(9)), Some(Limit { stop: Stop::StatementTime, after_ns: 5 }));
        assert_eq!(first_limit(Some(9), Some(5)), Some(Limit { stop: Stop::CallDeadline, after_ns: 5 }));
        assert_eq!(first_limit(Some(5), Some(5)), Some(Limit { stop: Stop::CallDeadline, after_ns: 5 }));
    }
}
