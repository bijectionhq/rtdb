//! What the writer does next.
//!
//! The writer orders everything that changes its database, so one turn runs at a time and nothing interrupts it. Before it
//! listens it plans: it reads what is due and when, and whether the flush cut and the unpublished bytes leave room for a
//! submission ([`Gates`]). What an earlier turn left queued goes before every source.
//!
//! A waiting control goes before a ready submission. A submission can end without a look at the controls, so behind an endless
//! queue of them a shutdown or a handover would never be heard (`verification/tla/Handover`).
//!
//! A cut that blocks intake is itself a source, so the writer that hears no submission always hears the cut's end.
//!
//! `verification/verus/writer_turns` proves the step, `verification/tla/Turns` checks its liveness, and `verification/tla/Handover`
//! checks it together with the burst, the log and the next writer.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, Posture};
#[cfg(verus_keep_ghost)]
use rtdb_effects::actor::exclusive::ExclusiveLaw;
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How the flush cut in flight bears on fresh submissions.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum CutBar {
    /// No cut is in flight.
    Idle,
    /// Submissions go on beside the cut, unless the unpublished bytes are at their limit.
    Beside,
    Blocking,
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl CutBar {
    /// `blocks` says whether the cut in flight, if there is one, keeps fresh submissions out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Idle == (blocks is None),
        out is Blocking == (blocks == Some(true)),
    ))]
    pub fn of(blocks: Option<bool>) -> Self {
        match blocks {
            None => Self::Idle,
            Some(true) => Self::Blocking,
            Some(false) => Self::Beside,
        }
    }
}

/// What the plan of a turn found.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub struct Gates {
    pub cut: CutBar,
    /// The unpublished bytes are at their limit.
    pub pressure: bool,
    /// A page of a bound's seeding is due now.
    pub seed_due: bool,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Turns {
    Planning,
    Listening(Gates),
    /// Runs one submission.
    Dispatching,
    /// Does a piece of the writer's own upkeep.
    Keeping,
    Ended,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriterSource {
    Revocations,
    Fences,
    /// The age limit of an idle writer's unpublished bytes.
    IdleCut,
    Relief,
    /// A due page of seeding, at most one in a while.
    SeedTurn,
    Controls,
    Input,
    /// The end of a step of the cut in flight.
    Cut,
    Ship,
    Shipped,
    Recovery,
    HoldLease,
    Expiry,
    Seeding,
    Reclaim,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriterEvent {
    /// A control or a submission waits from an earlier turn.
    Queued,
    Planned(Gates),
    Submission,
    Control,
    Upkeep,
    /// Nobody can submit any more.
    Closed,
    Done,
    /// The submission ended the writer.
    WriterEnded,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum WriterAct {
    Plan,
    Dispatch,
    Keep,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Gates {
        pub open spec fn admits(self) -> bool {
            self.cut is Idle || self.cut is Beside && !self.pressure
        }

        /// Whether the writer listens to `source` behind these gates.
        pub open spec fn hears(self, source: WriterSource) -> bool {
            match source {
                WriterSource::Input => self.admits(),
                WriterSource::Cut => !(self.cut is Idle),
                WriterSource::IdleCut | WriterSource::Relief => self.cut is Idle,
                WriterSource::SeedTurn => self.seed_due && !self.pressure,
                WriterSource::Seeding | WriterSource::Reclaim => !self.pressure,
                _ => true,
            }
        }
    }

    impl ExclusiveLaw for Turns {
        /// Every state is one that the writer can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Gates {
    /// Whether the writer takes a fresh submission.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == self.admits()))]
    fn admit(self) -> bool {
        match self.cut {
            CutBar::Idle => true,
            CutBar::Beside => !self.pressure,
            CutBar::Blocking => false,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Turns {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            // The writer listens only by the gates of a plan made after its last turn.
            out is Listening ==> self == out || self is Planning && event is Planned,
            (self is Dispatching || self is Keeping) && event is Done ==> out is Planning,
            // What waits is dispatched before any source is heard.
            self is Planning && event is Queued ==> out is Dispatching,
            self is Listening && event is Submission ==> out is Dispatching,
            self is Planning ==> (event matches WriterEvent::Planned(gates) ==> out == Turns::Listening(gates)),
            self is Listening && event is Control ==> out is Planning,
            out is Ended ==> self is Ended || self is Listening && event is Closed || self is Dispatching && event is WriterEnded,
            self is Ended ==> out is Ended,
    ))]
    pub fn turn(self, event: WriterEvent) -> Self {
        match (self, event) {
            (Self::Planning, WriterEvent::Queued) => Self::Dispatching,
            (Self::Planning, WriterEvent::Planned(gates)) => Self::Listening(gates),
            (Self::Listening(_), WriterEvent::Submission) => Self::Dispatching,
            (Self::Listening(_), WriterEvent::Control) => Self::Planning,
            (Self::Listening(_), WriterEvent::Upkeep) => Self::Keeping,
            (Self::Listening(_), WriterEvent::Closed) => Self::Ended,
            (Self::Dispatching | Self::Keeping, WriterEvent::Done) => Self::Planning,
            (Self::Dispatching, WriterEvent::WriterEnded) => Self::Ended,
            (state, _) => state,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExclusiveCore for Turns {
    type Source = WriterSource;
    type Message = WriterEvent;
    type Act = WriterAct;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures call_ensures(Turns::turn, (self, message), out)))]
    fn step(self, message: WriterEvent) -> Self {
        self.turn(message)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Turns::Planning => out == Posture::Acting(WriterAct::Plan),
        Turns::Listening(_) => out == Posture::<WriterAct>::Resting,
        Turns::Dispatching => out == Posture::Acting(WriterAct::Dispatch),
        Turns::Keeping => out == Posture::Acting(WriterAct::Keep),
        Turns::Ended => out == Posture::<WriterAct>::Ended,
    }))]
    fn posture(&self) -> Posture<WriterAct> {
        match self {
            Self::Planning => Posture::Acting(WriterAct::Plan),
            Self::Listening(_) => Posture::Resting,
            Self::Dispatching => Posture::Acting(WriterAct::Dispatch),
            Self::Keeping => Posture::Acting(WriterAct::Keep),
            Self::Ended => Posture::Ended,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out is Some == (*self matches Turns::Listening(gates) && gates.hears(source)),
        out matches Some(place) ==> place <= 14,
        source is Controls ==> (out matches Some(place) ==> place == 5),
        source is Input ==> (out matches Some(place) ==> place == 6),
    ))]
    fn rank(&self, source: WriterSource) -> Option<u8> {
        let Self::Listening(gates) = self else { return None };
        let idle = matches!(gates.cut, CutBar::Idle);
        let (listens, place) = match source {
            WriterSource::Revocations => (true, 0),
            WriterSource::Fences => (true, 1),
            WriterSource::IdleCut => (idle, 2),
            // Ahead of fresh writes: under pressure they would only be refused, and a due segment must end while there is
            // still room for the cut and root that release it.
            WriterSource::Relief => (idle, 3),
            // One page per turn ahead of fresh writes, so a busy writer still finishes a bound's seeding.
            WriterSource::SeedTurn => (gates.seed_due && !gates.pressure, 4),
            WriterSource::Controls => (true, 5),
            WriterSource::Input => (gates.admit(), 6),
            WriterSource::Cut => (!idle, 7),
            WriterSource::Ship => (true, 8),
            WriterSource::Shipped => (true, 9),
            WriterSource::Recovery => (true, 10),
            WriterSource::HoldLease => (true, 11),
            WriterSource::Expiry => (true, 12),
            WriterSource::Seeding => (!gates.pressure, 13),
            // Last, so a page runs only while nothing else is ready.
            WriterSource::Reclaim => (!gates.pressure, 14),
        };
        if listens { Some(place) } else { None }
    }
}

#[cfg(test)]
mod tests;
