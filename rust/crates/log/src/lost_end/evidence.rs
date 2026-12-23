//! What the control record of a declared loss must show before the segment it gives up is read or destroyed.
//!
//! The history that survives ends at or below the End. Where no image reaches the End, the records between the two are
//! given up as well, and the record accounts for every keeper that could hold them.
//!
//! `verification/verus/loss_evidence` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// How far the evidence of a loss reaches.
#[derive(Clone, Copy)]
pub struct Reach {
    /// The end of the durable point.
    pub durable: u64,
    pub end: u64,
    /// Whether the durable point covers all before the first position of the lost segment.
    pub covers_segment: bool,
    /// The last position of the history that the successor continues.
    pub survivor: u64,
    /// The durable point is a checkpoint that names no image.
    pub unrooted: bool,
    /// The record accounts for the segment that this checkpoint ends.
    pub accounted: bool,
}

/// Whether the record of the head at `predecessor` belongs to the head at `version`, which replaced it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> predecessor + 1 == version))]
pub fn replaced_by(predecessor: u64, version: u64) -> bool {
    predecessor < version && version - predecessor == 1
}

#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> reach.durable == reach.end && reach.covers_segment && reach.survivor <= reach.end
        && (reach.unrooted ==> reach.accounted),
))]
pub fn holds(reach: Reach) -> bool {
    reach.durable == reach.end && reach.covers_segment && reach.survivor <= reach.end
        && (!reach.unrooted || reach.accounted)
}

/// Whether records given up from `from` on follow the last one that survives, and `silent` and `absent` count as many
/// keepers as the segment has.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> survivor + 1 == from && silent + absent == members,
))]
pub fn complete(survivor: u64, from: u64, silent: usize, absent: usize, members: usize) -> bool {
    survivor < from && from - survivor == 1 && silent <= members && members - silent == absent
}

/// Whether a loss extends a chain of losses. A loss without its evidence names no history that survives, and a database
/// never succeeds itself or an earlier one.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> durable is Some && !succeeds_itself && !named_before,
))]
pub fn extends(durable: Option<u64>, succeeds_itself: bool, named_before: bool) -> bool {
    match durable {
        Some(_) => !succeeds_itself && !named_before,
        None => false,
    }
}
