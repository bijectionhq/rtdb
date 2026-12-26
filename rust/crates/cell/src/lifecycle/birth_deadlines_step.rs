//! Who arms the timers of a newly published head.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum State { Parked, Serving, Ended }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Owner { Birth, Writer, Nobody }

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verus_verify)]
pub(crate) enum Work { SlotsAndStages, StagesOnly, None }

#[cfg(verus_keep_ghost)]
verus! {
pub(crate) open spec fn state(parked: bool, hot: bool) -> State {
    if parked { State::Parked } else if hot { State::Serving } else { State::Ended }
}

pub(crate) open spec fn work(head: State) -> Work {
    match head {
        State::Parked => Work::SlotsAndStages,
        State::Serving => Work::StagesOnly,
        State::Ended => Work::None,
    }
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match store { Some(s) => Ok(s), None => Err(empty) },
))]
pub(crate) fn stage<T, R>(store: Option<T>, empty: R) -> Result<T, R> {
    match store {
        Some(deadlines) => Ok(deadlines),
        None => Err(empty),
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == state(false, hot),
))]
pub(crate) fn non_parked(hot: bool) -> State {
    if hot { State::Serving } else { State::Ended }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == state(parked, hot),
))]
pub(crate) fn head(parked: bool, hot: bool) -> State {
    if parked { State::Parked } else { non_parked(hot) }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == match head {
        State::Parked => Owner::Birth,
        State::Serving => Owner::Writer,
        State::Ended => Owner::Nobody,
    },
))]
pub(crate) fn row_owner(head: State) -> Owner {
    match head {
        State::Parked => Owner::Birth,
        State::Serving => Owner::Writer,
        State::Ended => Owner::Nobody,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(head is Ended),
))]
pub(crate) fn owns_stages(head: State) -> bool {
    matches!(head, State::Parked | State::Serving)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == work(head),
))]
pub(crate) fn plan(head: State) -> Work {
    if !owns_stages(head) {
        Work::None
    } else {
        match row_owner(head) {
            Owner::Birth => Work::SlotsAndStages,
            Owner::Writer | Owner::Nobody => Work::StagesOnly,
        }
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !(work is None),
))]
pub(crate) fn needs_reader(work: Work) -> bool {
    !matches!(work, Work::None)
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (work is SlotsAndStages),
))]
pub(crate) fn needs_slots(work: Work) -> bool {
    matches!(work, Work::SlotsAndStages)
}
