//! Which obligations of a derived copy are pending, and which observation of its destination each one accepts.
//!
//! `verification/verus/w34_c06_steps` mounts this file and `rust/crates/derivation` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The phase of an obligation without its digests.
#[derive(Clone, Copy)]
pub enum Stage {
    Bound,
    Prepared { was_empty: bool },
    Published,
    Retired,
}

#[cfg(verus_keep_ghost)]
verus! {

pub open spec fn pending(stage: Stage, reconciled: bool) -> bool {
    match stage {
        Stage::Bound | Stage::Retired => false,
        Stage::Prepared { .. } => true,
        Stage::Published => !reconciled,
    }
}

/// Whether the destination may hold rows, or none, at the birth that the obligation names.
pub open spec fn standing(stage: Stage, populated: bool) -> bool {
    match stage {
        Stage::Bound => !populated,
        Stage::Prepared { was_empty } => populated != was_empty,
        Stage::Published | Stage::Retired => populated,
    }
}

pub open spec fn next(generation: int, observed: int) -> bool {
    observed == generation + 1
}

/// The whole judgement of an observation.
pub open spec fn judged(current: bool, stands: bool, follows: bool, successor: Option<bool>, populated: bool) -> bool {
    if current { stands } else { populated && follows && successor == Some(true) }
}

}

/// Whether work is owed. A published copy owes its reconciliation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == pending(stage, reconciled)))]
pub(super) fn is_pending(stage: Stage, reconciled: bool) -> bool {
    match stage {
        Stage::Bound | Stage::Retired => false,
        Stage::Prepared { .. } => true,
        Stage::Published => !reconciled,
    }
}

/// Whether the observed birth is the one that the obligation names. One coordinate alone names none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (same_generation && same_head)))]
pub(super) fn is_current(same_generation: bool, same_head: bool) -> bool {
    same_generation && same_head
}

/// Whether the rows that were found fit the phase, at the birth that the obligation names.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == standing(stage, populated)))]
pub(super) fn may_stand(stage: Stage, populated: bool) -> bool {
    match stage {
        Stage::Bound => !populated,
        Stage::Prepared { was_empty } => populated != was_empty,
        Stage::Published | Stage::Retired => populated,
    }
}

/// Whether `observed` is the generation right after `generation`. The last one has none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == next(generation as int, observed as int)))]
pub(super) fn follows(generation: u64, observed: u64) -> bool {
    generation < u64::MAX && observed == generation + 1
}

/// Whether another birth is the prepared successor. `successor` compares its head with the prepared one, and is `None` in a
/// phase that prepares nothing.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(false, false, follows, successor, populated)))]
pub(super) fn succeeds(populated: bool, follows: bool, successor: Option<bool>) -> bool {
    match successor {
        Some(same) => populated && follows && same,
        None => false,
    }
}

/// Whether the obligation accepts the observation. At its own birth only the phase decides, and never the succession.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if current { stands } else { succeeds }))]
pub(super) fn accepted(current: bool, stands: bool, succeeds: bool) -> bool {
    if current { stands } else { succeeds }
}
