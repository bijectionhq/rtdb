//! Which events of the retained history a rebuilt run owns.
//!
//! A run owns the events that it holds. A rebuild that drops one of them loses its entry, and one that takes an event twice
//! or an event of another run counts a version twice. The Verus area is `run_claim`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What a rebuild does with one event of the retained history.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
// lean-link: run_claim
pub enum Claim {
    /// The run emits the entries of the event.
    Owned,
    /// Another run emits them.
    Elsewhere,
    /// The history shows an event of the run a second time, or otherwise than the run does.
    Refused,
}

#[cfg(verus_keep_ghost)]
verus! {

// lean-link: run_claim = RTDB.Read.RunDerivation.claims
pub open spec fn claims_spec(held: bool, unclaimed: bool, same: bool) -> Claim {
    if !held {
        Claim::Elsewhere
    } else if unclaimed && same {
        Claim::Owned
    } else {
        Claim::Refused
    }
}

}

/// `held` says that the run holds an event of this piece, `unclaimed` that the history has not shown it yet, and `same`
/// that both show one event.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == claims_spec(held, unclaimed, same)))]
pub fn claims(held: bool, unclaimed: bool, same: bool) -> Claim {
    match (held, unclaimed && same) {
        (false, _) => Claim::Elsewhere,
        (true, true) => Claim::Owned,
        (true, false) => Claim::Refused,
    }
}
