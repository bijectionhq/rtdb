//! What the exporter of step metrics does next.
//!
//! It rolls the registry to the next step and starts the publications that are due. Publications run beside it. A close
//! finishes the current step's publications, then rolls the partial last step and publishes that to every destination.
//! The whole close has one deadline, and whatever still runs then is dropped.
//!
//! `verification/verus/metric_stepping` proves the step, and `verification/tla/Stepping` checks its liveness.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, ExclusiveLaw, Posture};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "stepping_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod stepping_step;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stepping {
    Exporting,
    Rolling,
    Publishing,
    /// Joins what runs, and publishes the rolled step where that has not happened.
    Finishing,
    /// Rolls the partial step, publishes it everywhere and joins that.
    Closing,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SteppingSource {
    /// The exporter's handle.
    Close,
    /// The next step.
    Roll,
    /// The end of a publication.
    Published,
    /// The next publication that is due.
    Due,
    /// The end of the time that a close may take.
    Deadline,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SteppingEvent {
    Close,
    RollDue,
    Published,
    PublicationDue,
    Deadline,
    /// The act has ended.
    Done,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum SteppingAct {
    Roll,
    Publish,
    FinishStep,
    CloseRegistry,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Stepping {
        pub(super) open spec fn exports(self) -> bool { self is Exporting || self is Rolling || self is Publishing }

        pub(super) open spec fn closes(self) -> bool { self is Finishing || self is Closing }

        pub(super) open spec fn stance(self) -> Posture<SteppingAct> {
            match self {
                Stepping::Exporting => Posture::Resting,
                Stepping::Rolling => Posture::Acting(SteppingAct::Roll),
                Stepping::Publishing => Posture::Acting(SteppingAct::Publish),
                Stepping::Finishing => Posture::Acting(SteppingAct::FinishStep),
                Stepping::Closing => Posture::Acting(SteppingAct::CloseRegistry),
                Stepping::Ended => Posture::Ended,
            }
        }

        /// While it exports, a close goes before a step, a step before the end of a publication, and that before the next one.
        pub(super) open spec fn place(self, source: SteppingSource) -> Option<u8> {
            if self is Exporting {
                match source {
                    SteppingSource::Close => Some(0u8),
                    SteppingSource::Roll => Some(1u8),
                    SteppingSource::Published => Some(2u8),
                    SteppingSource::Due => Some(3u8),
                    SteppingSource::Deadline => None,
                }
            } else if self.closes() && source is Deadline {
                Some(0u8)
            } else {
                None
            }
        }
    }

    impl ExclusiveLaw for Stepping {
        /// Every state is one that the exporter can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Stepping {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            // An exporter that closes exports no further step.
            out.exports() ==> self.exports(),
            // The last partial step follows the end of the step before it.
            out is Closing ==> self is Finishing && event is Done || self is Closing,
            // Only a close that is complete or out of time ends the exporter.
            out is Ended ==> self is Ended || self is Closing && event is Done || self.closes() && event is Deadline,
            self is Exporting && event is Close ==> out is Finishing,
            self is Finishing && event is Done ==> out is Closing,
            self.closes() && event is Deadline ==> out is Ended,
            self is Ended ==> out is Ended,
    ))]
    pub(super) fn turn(self, event: SteppingEvent) -> Self {
        match (self, event) {
            (Self::Exporting, SteppingEvent::Close) => Self::Finishing,
            (Self::Exporting, SteppingEvent::RollDue) => Self::Rolling,
            (Self::Exporting, SteppingEvent::PublicationDue) => Self::Publishing,
            (Self::Rolling | Self::Publishing, SteppingEvent::Done) => Self::Exporting,
            (Self::Finishing, SteppingEvent::Done) => Self::Closing,
            (Self::Closing, SteppingEvent::Done) => Self::Ended,
            (Self::Finishing | Self::Closing, SteppingEvent::Deadline) => Self::Ended,
            (state, _) => state,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.closes()))]
    pub(super) fn is_closing(&self) -> bool {
        matches!(self, Self::Finishing | Self::Closing)
    }
}

#[cfg(not(verus_keep_ghost))]
impl ExclusiveLaw for Stepping {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExclusiveCore for Stepping {
    type Source = SteppingSource;
    type Message = SteppingEvent;
    type Act = SteppingAct;

    fn step(self, message: SteppingEvent) -> Self {
        self.turn(message)
    }

    fn posture(&self) -> Posture<SteppingAct> {
        stepping_step::posture_of(*self)
    }

    fn rank(&self, source: SteppingSource) -> Option<u8> {
        stepping_step::place_of(*self, source)
    }
}

#[cfg(test)]
mod tests;
