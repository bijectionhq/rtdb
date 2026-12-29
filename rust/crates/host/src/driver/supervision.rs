//! What a process's supervisor does next.
//!
//! It serves once its addresses are known, and stops for the first cause that reaches it. Only a requested shutdown drains
//! first. Its components are then stopped and joined, and nothing changes the cause any more.
//!
//! `verification/verus/host_supervision` proves the step, and `verification/tla/Supervision` checks its liveness.

#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::{ExclusiveCore, ExclusiveLaw, Posture};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[path = "supervision_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub(crate) mod supervision_step;

/// What made the process stop.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Cause {
    Drained,
    Killed,
    Requested,
    Failed,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Supervising {
    Starting,
    Serving,
    Draining,
    Stopping(Cause),
    Stopped(Cause),
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HostSource {
    /// The addresses, once the process may serve.
    Ready,
    /// The process's handle.
    Commands,
    /// The process's own request to exit.
    Exit,
    Components,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HostEvent {
    Ready,
    Shutdown,
    Stop(Cause),
    /// A component ended as it may.
    ComponentEnded,
    DrainEnded,
    AllStopped,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum HostAct {
    Drain,
    StopComponents,
}

#[cfg(verus_keep_ghost)]
verus! {
    impl Supervising {
        pub(super) open spec fn runs(self) -> bool { self is Starting || self is Serving }
    }

    impl ExclusiveLaw for Supervising {
        /// Every state is one that the process can be in.
        open spec fn holds(&self) -> bool { true }
    }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Supervising {
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            // The way of a process: it never serves again, and it stops once.
            out is Starting ==> self is Starting,
            out is Serving ==> self.runs(),
            out is Draining ==> self.runs() && event is Shutdown || self is Draining,
            self.runs() && event is Ready ==> out is Serving,
            self.runs() && !(event is Ready || event is Shutdown || event is Stop) ==> out == self,
            // It has stopped only after all its components have, and for the cause that it stopped for.
            self matches Supervising::Stopping(cause) ==> (event is AllStopped ==> out == Supervising::Stopped(cause)),
            self is Stopping && !(event is AllStopped) || self is Stopped ==> out == self,
            out is Stopped ==> self is Stopped || self is Stopping,
            // Whatever ends the process does so from both states in which it runs.
            event matches HostEvent::Stop(cause) ==> (self.runs() ==> out == Supervising::Stopping(cause)),
            event is Shutdown && self.runs() ==> out is Draining,
            // Only a drain that ended makes the process a drained one.
            self is Draining && event is DrainEnded ==> out == Supervising::Stopping(Cause::Drained),
            self is Draining && !(event is DrainEnded) ==> out == self,
    ))]
    pub(super) fn turn(self, event: HostEvent) -> Self {
        match (self, event) {
            (Self::Starting, HostEvent::Ready) => Self::Serving,
            (Self::Starting | Self::Serving, HostEvent::Shutdown) => Self::Draining,
            (Self::Starting | Self::Serving, HostEvent::Stop(cause)) => Self::Stopping(cause),
            (Self::Draining, HostEvent::DrainEnded) => Self::Stopping(Cause::Drained),
            (Self::Stopping(cause), HostEvent::AllStopped) => Self::Stopped(cause),
            (state, _) => state,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match *self {
        Supervising::Stopping(cause) => Some(cause),
        Supervising::Stopped(cause) => Some(cause),
        _ => None,
    }))]
    pub(super) fn cause(&self) -> Option<Cause> {
        match self {
            Self::Stopping(cause) | Self::Stopped(cause) => Some(*cause),
            Self::Starting | Self::Serving | Self::Draining => None,
        }
    }
}

#[cfg(not(verus_keep_ghost))]
impl ExclusiveLaw for Supervising {}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl ExclusiveCore for Supervising {
    type Source = HostSource;
    type Message = HostEvent;
    type Act = HostAct;

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures call_ensures(Supervising::turn, (self, message), out)))]
    fn step(self, message: HostEvent) -> Self {
        self.turn(message)
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match *self {
        Supervising::Starting | Supervising::Serving => out is Resting,
        Supervising::Draining => out == Posture::Acting(HostAct::Drain),
        Supervising::Stopping(_) => out == Posture::Acting(HostAct::StopComponents),
        Supervising::Stopped(_) => out is Ended,
    }))]
    fn posture(&self) -> Posture<HostAct> { supervision_step::posture_of(self) }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out == if supervision_step::heard(*self, source) { Some(supervision_step::order(source)) } else { None },
    ))]
    fn rank(&self, source: HostSource) -> Option<u8> { supervision_step::place_of(self, source) }
}

#[cfg(test)]
mod tests;
