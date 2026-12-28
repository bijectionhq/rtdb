//! What the served-log settler does next.
//!
//! It settles what is owed, then rests until more is owed or a time passes. When the time passes it reads the heads of the
//! databases with an open claim, and settles again. After a pass that failed it hears no new settlement until its retry is
//! due, because every checked head announces one and the settler would spin.
//!
//! A stop waits for the pass that runs: the settlement of a claim is appended before the claim is taken as settled.
//!
//! `verification/verus/served_settling` proves the step, and `verification/tla/Settling` checks its liveness.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, Posture};
#[cfg(verus_keep_ghost)]
use rtdb_effects::actor::exclusive::ExclusiveLaw;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

// The area `served_settling` mounts this file by its path, so this one is named by its own.
#[path = "settling/settling_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod settling_step;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Settling {
    /// Settles what is owed.
    Pass,
    /// `retry`: the last pass failed.
    Waiting { retry: bool },
    /// Reads the heads of the databases with an open claim.
    Reading,
    Stopped,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SettlingSource {
    Stop,
    Owed,
    Timer,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SettlingNews {
    Stop,
    Owed,
    TimeUp,
    Settled { failed: bool },
    HeadsRead,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SettlingAct {
    Settle,
    ReadHeads,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl ExclusiveLaw for Settling {
        /// Every state is one that the settler can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Settling {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            // A pass is taken up where it ended, and says whether the next one is a retry.
            self is Pass ==> (news matches SettlingNews::Settled { failed } ==> out == (Settling::Waiting { retry: failed })),
            self is Pass && !(news is Settled) ==> out is Pass,
            // Owed work wakes a successful pass immediately and leaves a pending retry alone.
            self is Waiting && news is Owed ==> out == if self == (Settling::Waiting { retry: true }) {
                self
            } else {
                Settling::Pass
            },
            self is Waiting && (news is Settled || news is HeadsRead) ==> out == self,
            self is Waiting && news is TimeUp ==> out is Reading,
            self is Waiting && news is Stop ==> out is Stopped,
            self is Stopped ==> out is Stopped,
            out is Stopped ==> self is Stopped || self is Waiting && news is Stop,
            // What was read is settled next.
            self is Reading && news is HeadsRead ==> out is Pass,
            self is Reading && !(news is HeadsRead) ==> out is Reading,
    ))]
    pub(super) fn turn(self, news: SettlingNews) -> Self {
        match (self, news) {
            (Self::Pass, SettlingNews::Settled { failed }) => Self::Waiting { retry: failed },
            (Self::Waiting { .. }, SettlingNews::Stop) => Self::Stopped,
            (Self::Waiting { retry: false }, SettlingNews::Owed) => Self::Pass,
            (Self::Waiting { .. }, SettlingNews::TimeUp) => Self::Reading,
            (Self::Reading, SettlingNews::HeadsRead) => Self::Pass,
            (state, _) => state,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExclusiveCore for Settling {
    type Source = SettlingSource;
    type Message = SettlingNews;
    type Act = SettlingAct;

    fn step(self, message: SettlingNews) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<SettlingAct> {
        settling_step::posture(*self)
    }

    fn rank(&self, source: SettlingSource) -> Option<u8> {
        settling_step::rank(*self, source)
    }
}

#[cfg(test)]
mod tests;
