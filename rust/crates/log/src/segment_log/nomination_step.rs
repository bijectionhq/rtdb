//! What a later segment of the chain says of a position in a dropped segment that a stale stand still names.
//!
//! A walk from a fresh head down to the named segment ends early where a segment between them is gone. A release of that
//! segment covers the whole log through its end. A loss of it covers only its own positions, and says nothing about a
//! position below it.
//!
//! `verification/verus/stale_nomination` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Why the walk ends at a segment above the named one.
#[derive(Clone, Copy)]
pub(super) enum Gap {
    /// A checkpoint covers the log through this position.
    Released(u64),
    /// The segment that begins here is lost.
    Lost(u64),
}

pub(super) enum Told {
    Released,
    Lost,
    /// The gap does not reach the position. Only the refusal of the named segment stands.
    Refused,
}

/// What `gap` says of the position `at` below it. `dropped` says that the key home decided the drop of the named segment.
/// The end of its lease alone is no drop, so no release above it changes that answer.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out is Released <==> dropped && (gap matches Gap::Released(through) && at <= through),
        out is Lost <==> (gap matches Gap::Lost(base) && base <= at),
))]
pub(super) fn told(at: u64, dropped: bool, gap: Gap) -> Told {
    match gap {
        Gap::Released(through) => if dropped && at <= through { Told::Released } else { Told::Refused },
        Gap::Lost(base) => if base <= at { Told::Lost } else { Told::Refused },
    }
}

#[cfg(all(test, not(verus_keep_ghost)))]
mod tests {
    use super::*;

    #[test]
    fn a_gap_answers_only_for_the_positions_that_it_reaches() {
        assert!(matches!(told(5, true, Gap::Released(5)), Told::Released));
        assert!(matches!(told(6, true, Gap::Released(5)), Told::Refused));
        assert!(matches!(told(5, false, Gap::Released(9)), Told::Refused));
        assert!(matches!(told(5, true, Gap::Lost(6)), Told::Refused));
        assert!(matches!(told(6, true, Gap::Lost(6)), Told::Lost));
    }
}
