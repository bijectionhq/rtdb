//! Whether a version that a caller derived something from is still the one in force.
//!
//! Every version of an expectation is compared here, for a read and for a write that is about to be ordered. One at its limit
//! cannot rise ([`super::advance_step::next_version`]), so it tells nothing of a further record and no expectation of it holds.
//! `verification/verus/epoch_step` mounts this file.

#![allow(unexpected_cfgs)]

use crate::cut_selection::{CutSelection, select_epoch};
#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// One version of an expectation beside the one in force.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub enum Compared {
    /// It is the version in force, or the caller names none.
    Holds,
    Moved,
    /// The version in force is at its limit.
    Exhausted,
}

/// Compares the version that a caller expects with the one in force.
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

/// Whether every entry holds. `held` answers for one entry, and its first refusal, in their order, is the answer.
#[allow(clippy::indexing_slicing, reason = "The loop reads below the length.")]
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires
        forall|entry: &T| #[trigger] call_requires(held, (entry,)),
    ensures
        out matches Ok(true) ==> forall|i: int| 0 <= i < entries@.len() ==> call_ensures(held, (&#[trigger] entries@[i],), Ok::<bool, E>(true)),
        out matches Ok(false) ==> exists|i: int| 0 <= i < entries@.len() && call_ensures(held, (&#[trigger] entries@[i],), Ok::<bool, E>(false)),
))]
pub fn all_hold<T, E, F: Fn(&T) -> Result<bool, E>>(entries: &[T], held: F) -> Result<bool, E> {
    let mut all = true;
    let mut next = 0;
    #[cfg_attr(verus_keep_ghost, verus_spec(
        invariant
            next <= entries@.len(),
            forall|entry: &T| #[trigger] call_requires(held, (entry,)),
            all ==> forall|i: int| 0 <= i < next ==> call_ensures(held, (&#[trigger] entries@[i],), Ok::<bool, E>(true)),
            !all ==> exists|i: int| 0 <= i < next && call_ensures(held, (&#[trigger] entries@[i],), Ok::<bool, E>(false)),
        decreases entries@.len() - next,
    ))]
    while next < entries.len() {
        match held(&entries[next]) {
            Ok(true) => {}
            Ok(false) => all = false,
            Err(refusal) => return Err(refusal),
        }
        next += 1;
    }
    Ok(all)
}
