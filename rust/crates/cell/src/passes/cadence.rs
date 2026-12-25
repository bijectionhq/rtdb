//! When a job that works in passes rests, works and ends.
//!
//! One pass runs at a time, and the next one starts only when the job says that it is due. A stop is heard at rest and
//! during a pass, goes before everything else, and drops the pass where it stands.
//!
//! `verification/verus/cadence` proves the step.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, Posture};
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use rtdb_effects::actor::exclusive::ExclusiveLaw;
#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum Cadence {
    /// Waits until the next pass is due.
    Resting,
    Working,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
pub(super) enum CadenceSource {
    Stop,
    Due,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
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
pub(super) enum CadenceAct {
    Pass,
}

#[cfg(all(verus_keep_ghost, not(feature = "verus")))]
verus! {
    impl ExclusiveLaw for Cadence {
        /// Every state is one that a job can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl Cadence {
    #[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_spec(out =>
        ensures
            news is Stop || self is Ended ==> out is Ended,
            // A pass follows only a rest that ended because the pass was due.
            out is Working ==> (self is Resting && news is Due) || (self is Working && !(news is Passed)),
            self is Resting && news is Due ==> out is Working,
            self is Resting && news is Over ==> out is Ended,
            self is Working && news is Passed ==> out is Resting,
            out is Ended ==> self is Ended || news is Stop || (self is Resting && news is Over),
    ))]
    pub(super) fn turn(self, news: CadenceNews) -> Self {
        match (self, news) {
            (Self::Ended, _) | (_, CadenceNews::Stop) | (Self::Resting, CadenceNews::Over) => Self::Ended,
            (Self::Resting, CadenceNews::Due) => Self::Working,
            (Self::Working, CadenceNews::Passed) => Self::Resting,
            (state, _) => state,
        }
    }
}

#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), verus_verify)]
impl ExclusiveCore for Cadence {
    type Source = CadenceSource;
    type Message = CadenceNews;
    type Act = CadenceAct;

    fn step(self, message: CadenceNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<CadenceAct> {
        match self {
            Self::Resting => Posture::Resting,
            Self::Working => Posture::Acting(CadenceAct::Pass),
            Self::Ended => Posture::Ended,
        }
    }

    fn rank(&self, source: CadenceSource) -> Option<u8> {
        match (self, source) {
            (Self::Resting | Self::Working, CadenceSource::Stop) => Some(0),
            (Self::Resting, CadenceSource::Due) => Some(1),
            (_, _) => None,
        }
    }
}
