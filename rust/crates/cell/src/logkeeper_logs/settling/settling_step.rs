//! What the served-log settler does in each state, and to which news it listens in which order.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::Posture;
use super::{Settling, SettlingAct, SettlingSource};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Only a settler that rests listens, and not to what is owed before the retry of a failed pass.
pub(super) open spec fn heard(state: Settling, source: SettlingSource) -> bool {
    state is Waiting && !(source is Owed && state == (Settling::Waiting { retry: true }))
}

pub(super) open spec fn placed(source: SettlingSource) -> u8 {
    match source { SettlingSource::Stop => 0, SettlingSource::Owed => 1, SettlingSource::Timer => 2 }
}

/// No two sources share a place, so the driver always knows which one goes first.
proof fn a_place_names_one_source(one: SettlingSource, other: SettlingSource)
    ensures placed(one) == placed(other) ==> one == other,
{
}

/// A failed pass leaves the settler deaf to what is owed, and to nothing else.
proof fn a_retry_only_hides_what_is_owed(source: SettlingSource)
    ensures
        heard(Settling::Waiting { retry: false }, source),
        heard(Settling::Waiting { retry: true }, source) <==> !(source is Owed),
{
}
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> state is Waiting))]
pub(super) fn is_waiting(state: Settling) -> bool {
    match state {
        Settling::Waiting { .. } => true,
        Settling::Pass | Settling::Reading | Settling::Stopped => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> state == (Settling::Waiting { retry: true })))]
pub(super) fn awaits_retry(state: Settling) -> bool {
    match state {
        Settling::Waiting { retry } => retry,
        Settling::Pass | Settling::Reading | Settling::Stopped => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> heard(state, source)))]
pub(super) fn hears(state: Settling, source: SettlingSource) -> bool {
    let open = match source {
        SettlingSource::Owed => !awaits_retry(state),
        SettlingSource::Stop | SettlingSource::Timer => true,
    };
    is_waiting(state) && open
}

/// A stop goes before what is owed, and that before the passing of time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == placed(source)))]
pub(super) fn place(source: SettlingSource) -> u8 {
    match source {
        SettlingSource::Stop => 0,
        SettlingSource::Owed => 1,
        SettlingSource::Timer => 2,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if heard(state, source) { Some(placed(source)) } else { None },
))]
pub(super) fn rank(state: Settling, source: SettlingSource) -> Option<u8> {
    if hears(state, source) { Some(place(source)) } else { None }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == match state {
    Settling::Pass => Some(SettlingAct::Settle),
    Settling::Reading => Some(SettlingAct::ReadHeads),
    Settling::Waiting { .. } | Settling::Stopped => None,
}))]
pub(super) fn act(state: Settling) -> Option<SettlingAct> {
    match state {
        Settling::Pass => Some(SettlingAct::Settle),
        Settling::Reading => Some(SettlingAct::ReadHeads),
        Settling::Waiting { .. } | Settling::Stopped => None,
    }
}

/// What a state without an act does: a settler that waits rests, and any other has ended.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if state is Waiting {
    Posture::<SettlingAct>::Resting
} else {
    Posture::<SettlingAct>::Ended
}))]
pub(super) fn idle_posture(state: Settling) -> Posture<SettlingAct> {
    if is_waiting(state) { Posture::Resting } else { Posture::Ended }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match state {
    Settling::Pass => out == Posture::Acting(SettlingAct::Settle),
    Settling::Waiting { .. } => out == Posture::<SettlingAct>::Resting,
    Settling::Reading => out == Posture::Acting(SettlingAct::ReadHeads),
    Settling::Stopped => out == Posture::<SettlingAct>::Ended,
}))]
pub(super) fn posture(state: Settling) -> Posture<SettlingAct> {
    match act(state) {
        Some(act) => Posture::Acting(act),
        None => idle_posture(state),
    }
}
