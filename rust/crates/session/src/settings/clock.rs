//! The clock that the queries of a connection read. Verus area `session_values`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use rtdb_storage_encoding::instant_text::Instant;

/// The connection's query clock: live, or fixed at an instant that restricts the session to read-only work (Pass A §2).
#[cfg_attr(all(verus_keep_ghost, not(feature = "verus")), vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(serde::Serialize, serde::Deserialize))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify(external_derive(Serialize), external_derive(Deserialize)))]
pub enum SessionClock {
    Live,
    Fixed(Instant),
}

#[allow(clippy::derivable_impls, reason = "Verus needs the postcondition on the default clock.")]
#[cfg_attr(verus_keep_ghost, verus_verify)]
impl Default for SessionClock {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out is Live))]
    fn default() -> Self { Self::Live }
}

#[cfg_attr(verus_keep_ghost, verus_verify)]
impl SessionClock {
    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match instant {
        Some(at) => out == SessionClock::Fixed(at),
        None => out is Live,
    }))]
    pub fn from_option(instant: Option<Instant>) -> Self {
        match instant {
            Some(at) => Self::Fixed(at),
            None => Self::Live,
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match self {
        SessionClock::Fixed(at) => out == Some(at),
        SessionClock::Live => out is None,
    }))]
    pub fn fixed(self) -> Option<Instant> {
        match self {
            Self::Live => None,
            Self::Fixed(instant) => Some(instant),
        }
    }

    #[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (self is Fixed)))]
    pub fn is_fixed(self) -> bool { matches!(self, Self::Fixed(_)) }
}
