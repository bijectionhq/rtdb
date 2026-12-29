//! Whether a read follower takes one more relayed read, and when its drain is over. Verus area `relay_admission`.
//!
//! A follower that is scaled in closes admission first and leaves only once each read that it took has ended.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Where a follower's relayed reads stand: while it admits, each relayed read in flight holds a permit; once it
/// drains, it refuses new relays and the ones in flight finish.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum RelayAdmission {
    Admitting { in_flight: usize },
    Draining { in_flight: usize },
}

#[cfg(verus_keep_ghost)]
verus! {

/// The permits that are out.
pub open spec fn permits(admission: RelayAdmission) -> int {
    match admission {
        RelayAdmission::Admitting { in_flight } => in_flight as int,
        RelayAdmission::Draining { in_flight } => in_flight as int,
    }
}

} // verus!

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl RelayAdmission {
    /// With one more permit out, or `None` for a follower that drains.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        ensures
            self is Draining ==> out is None,
            self is Admitting && permits(self) < usize::MAX ==> out is Some,
            out matches Some(next) ==> next is Admitting && permits(next) == permits(self) + 1,
    ))]
    pub(super) fn admitted(self) -> Option<Self> {
        match self {
            Self::Admitting { in_flight } => if in_flight < usize::MAX {
                Some(Self::Admitting { in_flight: in_flight + 1 })
            } else {
                None
            },
            Self::Draining { .. } => None,
        }
    }

    /// Admits no more. The permits that are out stay out.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Draining, permits(out) == permits(self)))]
    pub(super) fn closed(self) -> Self {
        match self {
            Self::Admitting { in_flight } => Self::Draining { in_flight },
            Self::Draining { in_flight } => Self::Draining { in_flight },
        }
    }

    /// With one permit back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out =>
        requires permits(self) > 0,
        ensures out is Draining <==> self is Draining, permits(out) == permits(self) - 1,
    ))]
    pub(super) fn released(self) -> Self {
        match self {
            Self::Admitting { in_flight } => Self::Admitting { in_flight: in_flight - 1 },
            Self::Draining { in_flight } => Self::Draining { in_flight: in_flight - 1 },
        }
    }

    /// Whether the follower can leave: it admits nothing more, and every permit is back.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> self is Draining && permits(self) == 0))]
    pub(super) fn is_drained(self) -> bool {
        match self {
            Self::Draining { in_flight } => in_flight == 0,
            Self::Admitting { .. } => false,
        }
    }

    /// The new watch value and whether the caller acquired a permit.
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
        out.1 <==> (self is Admitting && permits(self) < usize::MAX),
        out.1 ==> (out.0 is Admitting && permits(out.0) == permits(self) + 1),
        !out.1 ==> out.0 == self,
    ))]
    pub(super) fn relay_permit(self) -> (Self, bool) {
        match self.admitted() {
            Some(next) => (next, true),
            None => (self, false),
        }
    }
}
