//! When a job that works in passes rests, works and ends.
//!
//! One pass runs at a time, and the next one starts only when the job says that it is due. A stop is heard at rest and
//! during a pass, goes before everything else, and drops the pass where it stands.
//!
//! `verification/verus/cadence` proves the step.

#![allow(unexpected_cfgs)]

use std::cmp::Ordering;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// A pass is due at its deadline and remains due if the clock has passed it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> now_vs_deadline is Less))]
pub(super) fn wait_for_tick(now_vs_deadline: Ordering) -> bool {
    matches!(now_vs_deadline, Ordering::Less)
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cadence {
    /// Waits until the next pass is due.
    Resting,
    Working,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CadenceSource {
    Stop,
    Due,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CadenceNews {
    Stop,
    Due,
    /// No pass will be due any more.
    Over,
    Passed,
}

/// The one act: a pass of the job.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum CadenceAct {
    Pass,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cadence {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            news is Stop || self is Ended ==> out is Ended,
            // A pass follows only a rest that ended because the pass was due.
            out is Working ==> (self is Resting && news is Due) || (self is Working && !(news is Passed)),
            self is Resting && news is Due ==> out is Working,
            self is Resting && news is Over ==> out is Ended,
            self is Working && news is Passed ==> out is Resting,
            out is Ended ==> self is Ended || news is Stop || (self is Resting && news is Over),
            self is Working && (news is Due || news is Over) ==> out is Working,
            self is Resting && news is Passed ==> out is Resting,
    ))]
    pub(super) fn turn(self, news: CadenceNews) -> Self {
        match (self, news) {
            (Self::Ended, _) | (_, CadenceNews::Stop) | (Self::Resting, CadenceNews::Over) => Self::Ended,
            (Self::Resting, CadenceNews::Due) => Self::Working,
            (Self::Working, CadenceNews::Passed) => Self::Resting,
            (state, _) => state,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            out == Some(0u8) <==> !(self is Ended) && source is Stop,
            out == Some(1u8) <==> self is Resting && source is Due,
            out is None <==> self is Ended || (self is Working && source is Due),
    ))]
    pub(super) fn priority(self, source: CadenceSource) -> Option<u8> {
        match (self, source) {
            (Self::Resting | Self::Working, CadenceSource::Stop) => Some(0),
            (Self::Resting, CadenceSource::Due) => Some(1),
            (Self::Working, CadenceSource::Due) | (Self::Ended, _) => None,
        }
    }
}

/// Age saturates at the largest signed millisecond interval. A report requires strictly
/// more time than the threshold, so its whole milliseconds suffice even for a fractional threshold.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Some <==> now - since > after_millis && after_millis < i64::MAX,
        out is Some ==> out == Some(now),
))]
pub(super) fn report_time(since: i64, now: i64, after_millis: u128) -> Option<i64> {
    let elapsed = now as i128 - since as i128;
    if elapsed > 0 && after_millis < i64::MAX as u128 && elapsed as u128 > after_millis {
        Some(now)
    } else {
        None
    }
}
