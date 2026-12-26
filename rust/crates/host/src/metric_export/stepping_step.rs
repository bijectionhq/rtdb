//! What each state of the exporter does and which sources it hears.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

use rtdb_effects::actor::exclusive::Posture;

use super::{Stepping, SteppingAct, SteppingSource};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == state.stance(),
        out is Resting <==> state is Exporting,
        out is Ended <==> state is Ended,
))]
pub(super) fn posture_of(state: Stepping) -> Posture<SteppingAct> {
    match state {
        Stepping::Exporting => Posture::Resting,
        Stepping::Rolling => Posture::Acting(SteppingAct::Roll),
        Stepping::Publishing => Posture::Acting(SteppingAct::Publish),
        Stepping::Finishing => Posture::Acting(SteppingAct::FinishStep),
        Stepping::Closing => Posture::Acting(SteppingAct::CloseRegistry),
        Stepping::Ended => Posture::Ended,
    }
}

/// The place of a source among those that the state hears, the lowest first.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == state.place(source)))]
pub(super) fn place_of(state: Stepping, source: SteppingSource) -> Option<u8> {
    match (state, source) {
        (Stepping::Exporting, SteppingSource::Close) => Some(0),
        (Stepping::Exporting, SteppingSource::Roll) => Some(1),
        (Stepping::Exporting, SteppingSource::Published) => Some(2),
        (Stepping::Exporting, SteppingSource::Due) => Some(3),
        (Stepping::Finishing | Stepping::Closing, SteppingSource::Deadline) => Some(0),
        (_, _) => None,
    }
}
