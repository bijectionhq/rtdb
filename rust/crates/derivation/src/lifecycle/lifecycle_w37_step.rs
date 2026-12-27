//! Which registry can be read, which operation may start, and what a visit leaves of the debt of an obligation.
//!
//! `verification/verus/w37_c03_steps` mounts this file and `rust/crates/derivation` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The phase of a stored obligation, with what its digests say of each other.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Shape {
    Bound,
    /// `apart` says that neither the successor nor a staged object is the live head.
    Staged { was_empty: bool, apart: bool },
    /// Prepared without staging.
    Atomic,
    Published,
    Retired,
}

/// What a visit without a selected operation does to its obligation.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Discharge {
    Settle,
    /// The predecessor remains live, and the staged publication remains owed.
    Keep,
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn coherent(shape: Shape, generation: u64, progress: usize, visited: bool) -> bool {
    match shape {
        Shape::Bound => progress == 0 && !visited,
        Shape::Staged { was_empty, apart } => was_empty == (generation == 0) && (was_empty || apart),
        Shape::Atomic => true,
        Shape::Published => generation > 0,
        Shape::Retired => progress == 0 && visited,
    }
}

/// An obligation without debt keeps nothing that only a cleanup needs.
pub(super) open spec fn accounted(owed: bool, staged: usize, live_turn: bool, rejected: bool) -> bool {
    owed || (staged == 0 && !live_turn && !rejected)
}

pub(super) open spec fn cleaning(owed: bool, live: bool) -> bool { owed && !live }

pub(super) open spec fn alternates(owed: bool, cleaned: bool) -> bool { owed && cleaned }

pub(super) open spec fn visited(populated: bool, deferred: bool, at: u64) -> Option<u64> {
    if populated && !deferred { Some(at) } else { None }
}

}

/// Whether `count` things stay within `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count <= most))]
pub(super) fn fits(count: usize, most: usize) -> bool {
    count <= most
}

/// Whether the parts of a stored obligation agree with its phase.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == coherent(shape, generation, progress, visited)))]
pub(super) fn well_formed(shape: Shape, generation: u64, progress: usize, visited: bool) -> bool {
    match shape {
        Shape::Bound => progress == 0 && !visited,
        Shape::Staged { was_empty, apart } => was_empty == (generation == 0) && (was_empty || apart),
        Shape::Atomic => true,
        Shape::Published => generation != 0,
        Shape::Retired => progress == 0 && visited,
    }
}

/// Whether a stored obligation owes the cleanup that its private objects, its turn or its failure speak of.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == accounted(owed, staged, live_turn, rejected)))]
pub(super) fn is_accounted(owed: bool, staged: usize, live_turn: bool, rejected: bool) -> bool {
    owed || (staged == 0 && !live_turn && !rejected)
}

/// Whether a registration may be cancelled: nothing was ever published there, and the destination says the same.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> bound && !populated && admitted))]
pub(super) fn may_cancel(bound: bool, populated: bool, admitted: bool) -> bool {
    bound && !populated && admitted
}

/// Whether a list of objects may be staged over a destination. `reuses_head` says that the live head is among them or is the
/// successor, which matters only where there is a live head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> valid && populated == (generation != 0) && !(populated && reuses_head),
))]
pub(super) fn may_stage(valid: bool, populated: bool, generation: u64, reuses_head: bool) -> bool {
    valid && populated == (generation != 0) && (!populated || !reuses_head)
}

/// The number of the next attempt. No attempt takes the number of an earlier one, so the last number has none after it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    attempts < u64::MAX ==> out == Some((attempts + 1) as u64),
    attempts == u64::MAX ==> out is None,
))]
pub(super) fn next_attempt(attempts: u64) -> Option<u64> {
    if attempts < u64::MAX { Some(attempts + 1) } else { None }
}

/// Whether a visit is the turn of the cleanup.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == cleaning(owed, live)))]
pub(super) fn takes_cleanup(owed: bool, live: bool) -> bool {
    owed && !live
}

/// Whether the next visit is the turn of the live head: a cleanup had this one and is still owed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == alternates(owed, cleaned)))]
pub(super) fn gives_live_turn(owed: bool, cleaned: bool) -> bool {
    owed && cleaned
}

/// Whether the source stands behind an answer. One that settles needs an observation of exactly the position of the visit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> !settles || observed == Some(at)))]
pub(super) fn is_attested(settles: bool, observed: Option<u64>, at: u64) -> bool {
    match observed {
        Some(position) => !settles || position == at,
        None => !settles,
    }
}

/// What a visit without a selected operation does. While staging is owed it can only show that the predecessor is live.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Settle <==> !owed,
    out is Keep <==> owed && same_generation && populated && !retires,
))]
pub(super) fn discharge(owed: bool, same_generation: bool, populated: bool, retires: bool) -> Discharge {
    if !owed {
        Discharge::Settle
    } else if same_generation && populated && !retires {
        Discharge::Keep
    } else {
        Discharge::Refuse
    }
}

/// When an obligation was last reconciled. A deferral reconciles nothing, and neither does an empty destination.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == visited(populated, deferred, at)))]
pub(super) fn visited_at(populated: bool, deferred: bool, at: u64) -> Option<u64> {
    if populated && !deferred { Some(at) } else { None }
}

/// Whether an obligation owes a visit. Under a coverage that `changed`, every published copy owes one again.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> pending || (changed && published)))]
pub(super) fn owes_visit(pending: bool, changed: bool, published: bool) -> bool {
    pending || (changed && published)
}
