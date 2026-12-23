//! Whether an epoch that a caller derived something from is still the one in force.
//!
//! Every epoch of an expectation is compared here, for a read and for a write that is about to be ordered. An epoch at its limit
//! cannot rise ([`super::advance_step::next_epoch`]), so it tells nothing of a further record and no expectation of it holds.
//! `verification/verus/epoch_step` mounts this file.

#![allow(unexpected_cfgs)]

use crate::cut_selection::{CutSelection, select_epoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One epoch of an expectation beside the one in force.
#[derive(Clone, Copy)]
#[cfg_attr(not(verus_keep_ghost), derive(Debug, PartialEq, Eq))]
pub enum Compared {
    /// It is the epoch in force, or the caller names none.
    Holds,
    Moved,
    /// The epoch in force is at its limit.
    Exhausted,
}

/// Compares the epoch that a caller expects with the one in force.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Holds <==> expected is None || (expected == Some(observed) && observed < u64::MAX),
    out is Exhausted <==> expected is Some && observed == u64::MAX,
))]
pub fn compare(expected: Option<u64>, observed: u64) -> Compared {
    let Some(wanted) = expected else { return Compared::Holds; };
    if observed == u64::MAX { return Compared::Exhausted; }
    match select_epoch(wanted, observed) {
        CutSelection::Admitted => Compared::Holds,
        CutSelection::Retired | CutSelection::Ahead => Compared::Moved,
    }
}
