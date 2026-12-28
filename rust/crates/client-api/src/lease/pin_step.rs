//! Pin ownership across cancellation and settlement.
//! Mounted by `verification/verus/w37_c09_steps`.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
pub(super) enum Cleanup {
    Placement,
    Recorded,
    InFlight,
    Released,
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> requested > current))]
pub(super) fn extends(current: i64, requested: i64) -> bool {
    current < requested
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Cleanup {
    /// Cancellation in flight must leave a placement in storage.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Placement ==> out is InFlight,
        !(self is Placement) ==> out == self,
    ))]
    pub(super) fn handed_off(self) -> Self {
        match self {
            Self::Placement => Self::InFlight,
            Self::Recorded | Self::InFlight | Self::Released => self,
        }
    }

    /// An applied removal frees a recorded pin. A failed insertion frees a new pin.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        self is Recorded ==> out == if applied { Cleanup::Placement } else { Cleanup::Recorded },
        self is InFlight ==> out == if applied { Cleanup::InFlight } else { Cleanup::Placement },
        (self is Placement || self is Released) ==> out == self,
    ))]
    pub(super) fn settled(self, applied: bool) -> Self {
        match (self, applied) {
            (Self::Recorded, true) | (Self::InFlight, false) => Self::Placement,
            (Self::Recorded, false) | (Self::InFlight, true) | (Self::Placement | Self::Released, _) => self,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self is Placement))]
    pub(super) fn release_due(self) -> bool {
        matches!(self, Self::Placement)
    }
}
