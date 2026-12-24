//! What a root rests on when it is published, and what a derived job's object is held by.
//!
//! `verification/verus/root_basis` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether the masking mark was read for this root: it is the one of the root's database, and it answers for every erase
/// through the root's frontier. `told` is the last version that it answers for.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_database && frontier <= told)))]
pub fn answers_for(same_database: bool, told: u64, frontier: u64) -> bool { same_database && told >= frontier }

/// Whether a claim of the writer `claimant`, which ends at `ends`, holds an object for a job of the writer `epoch` until
/// `until`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (claimant == epoch && until <= ends)))]
pub fn holds_object(claimant: u64, ends: u64, epoch: u64, until: u64) -> bool { claimant == epoch && ends >= until }

/// How a root that was built again for a cut compares with the one that the log holds for it.
#[derive(Clone, Copy)]
pub struct Again {
    pub same_object: bool,
    pub same_fold: bool,
    pub same_chain: bool,
    pub same_time: bool,
    pub same_frontier: bool,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn identical(again: Again) -> bool {
    again.same_object && again.same_fold && again.same_chain && again.same_time && again.same_frontier
}

} // verus!

/// Whether a second publication of a cut is the first one in everything that the cut decides.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == identical(again)))]
pub fn repeats(again: Again) -> bool {
    again.same_object && again.same_fold && again.same_chain && again.same_time && again.same_frontier
}

/// Whether a prepared root still belongs to the state: the cut stands at `now`, where it was `prepared`, the newest root is
/// still the one before it, and the catalog did not change.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (now == prepared && same_predecessor && same_catalog)))]
pub fn still_stands(now: u64, prepared: u64, same_predecessor: bool, same_catalog: bool) -> bool {
    now == prepared && same_predecessor && same_catalog
}
