//! What each state of a supervisor hears, in which order, and what it does until then.
//!
//! `verification/verus/w27_c01_steps` and `verification/verus/host_supervision` mount this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_effects::actor::exclusive::Posture;

use super::{HostAct, HostSource, Supervising};

#[cfg(verus_keep_ghost)]
verus! {

/// The order in which a process that runs takes its news. A command outranks an exit, and an exit the end of a component.
pub(super) open spec fn order(source: HostSource) -> u8 {
    match source {
        HostSource::Ready => 0,
        HostSource::Commands => 1,
        HostSource::Exit => 2,
        HostSource::Components => 3,
    }
}

/// Whether `state` listens to `source`. The addresses come once, and nothing is heard after the process began to end.
pub(super) open spec fn heard(state: Supervising, source: HostSource) -> bool {
    if source is Ready { state is Starting } else { state.runs() }
}

/// The act of `state`, which only the end of that act can follow.
pub(super) open spec fn acts(state: Supervising) -> Option<HostAct> {
    match state {
        Supervising::Draining => Some(HostAct::Drain),
        Supervising::Stopping(_) => Some(HostAct::StopComponents),
        _ => None,
    }
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == state.runs()))]
pub(super) fn is_running(state: &Supervising) -> bool {
    match state {
        Supervising::Starting | Supervising::Serving => true,
        Supervising::Draining | Supervising::Stopping(_) | Supervising::Stopped(_) => false,
    }
}

/// Whether the process still waits for its addresses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*state is Starting)))]
pub(super) fn awaits_addresses(state: &Supervising) -> bool {
    match state {
        Supervising::Starting => true,
        Supervising::Serving | Supervising::Draining | Supervising::Stopping(_) | Supervising::Stopped(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (*state is Stopped)))]
pub(super) fn is_over(state: &Supervising) -> bool {
    match state {
        Supervising::Stopped(_) => true,
        Supervising::Starting | Supervising::Serving | Supervising::Draining | Supervising::Stopping(_) => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == order(source)))]
pub(super) fn order_of(source: HostSource) -> u8 {
    match source {
        HostSource::Ready => 0,
        HostSource::Commands => 1,
        HostSource::Exit => 2,
        HostSource::Components => 3,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == heard(*state, source)))]
pub(super) fn hears(state: &Supervising, source: HostSource) -> bool {
    match source {
        HostSource::Ready => awaits_addresses(state),
        HostSource::Commands | HostSource::Exit | HostSource::Components => is_running(state),
    }
}

/// The place of `source` among those that `state` listens to, or none where it does not listen.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if heard(*state, source) { Some(order(source)) } else { None },
))]
pub(super) fn place_of(state: &Supervising, source: HostSource) -> Option<u8> {
    if hears(state, source) { Some(order_of(source)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == acts(*state)))]
pub(super) fn act_of(state: &Supervising) -> Option<HostAct> {
    match state {
        Supervising::Draining => Some(HostAct::Drain),
        Supervising::Stopping(_) => Some(HostAct::StopComponents),
        Supervising::Starting | Supervising::Serving | Supervising::Stopped(_) => None,
    }
}

/// What `state` does until the next message. A process rests only while it runs, and it ends once.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Resting <==> state.runs(),
        out is Ended <==> *state is Stopped,
        acts(*state) matches Some(act) ==> out == Posture::Acting(act),
))]
pub(super) fn posture_of(state: &Supervising) -> Posture<HostAct> {
    match act_of(state) {
        Some(act) => Posture::Acting(act),
        None => if is_over(state) { Posture::Ended } else { Posture::Resting },
    }
}
