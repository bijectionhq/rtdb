//! Flight SQL driver events and the close, drain, close, report sequence.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(crate) enum Event { Cancelled, Tick, Judged }

pub(crate) enum Turn { Continue, Sweep, Stop }

#[derive(Clone, Copy)]
pub(crate) enum Shutdown { Close, Drain, CloseAgain, Report }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn response(event: Event) -> Turn {
    match event {
        Event::Cancelled => Turn::Stop,
        Event::Tick => Turn::Sweep,
        Event::Judged => Turn::Continue,
    }
}

pub(crate) open spec fn following(stage: Shutdown) -> Option<Shutdown> {
    match stage {
        Shutdown::Close => Some(Shutdown::Drain),
        Shutdown::Drain => Some(Shutdown::CloseAgain),
        Shutdown::CloseAgain => Some(Shutdown::Report),
        Shutdown::Report => None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> event is Cancelled,
))]
pub(crate) fn stops(event: Event) -> bool {
    matches!(event, Event::Cancelled)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> event is Tick,
))]
pub(crate) fn sweeps(event: Event) -> bool {
    matches!(event, Event::Tick)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == response(event),
))]
pub(crate) fn turn(event: Event) -> Turn {
    if stops(event) { Turn::Stop }
    else if sweeps(event) { Turn::Sweep }
    else { Turn::Continue }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == Shutdown::Close,
))]
pub(crate) fn begin_shutdown() -> Shutdown {
    Shutdown::Close
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (stage is Close || stage is CloseAgain),
))]
pub(crate) fn closes(stage: Shutdown) -> bool {
    matches!(stage, Shutdown::Close | Shutdown::CloseAgain)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stage is Close || stage is CloseAgain,
    ensures out == if stage is Close { Shutdown::Drain } else { Shutdown::Report },
))]
pub(crate) fn after_close(stage: Shutdown) -> Shutdown {
    match stage {
        Shutdown::Close => Shutdown::Drain,
        Shutdown::CloseAgain | Shutdown::Drain | Shutdown::Report => Shutdown::Report,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires stage is Drain || stage is Report,
    ensures out == if stage is Drain { Some(Shutdown::CloseAgain) } else { None },
))]
pub(crate) fn after_calls(stage: Shutdown) -> Option<Shutdown> {
    if matches!(stage, Shutdown::Drain) { Some(Shutdown::CloseAgain) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == following(stage),
))]
pub(crate) fn next(stage: Shutdown) -> Option<Shutdown> {
    if closes(stage) { Some(after_close(stage)) } else { after_calls(stage) }
}
