//! Which step may be proposed over which phase of a route, and what a move needs before it is reserved.
//!
//! `verification/verus/w33_c10_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

use super::phase_step::Phase;

/// What a step asks of the route, without the pools and databases that it names.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Asked {
    /// A claim, or either reservation of a birth.
    Birth,
    PublishBirth,
    /// The name goes to another database, or the database to another pool.
    Leave,
    Admit,
    /// An admitted move ends, either way.
    Settle,
    Vacate,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn applies(asked: Asked, phase: Phase) -> bool {
    match asked {
        Asked::Birth => phase is Vacant,
        Asked::PublishBirth => phase is BirthReserved,
        Asked::Leave => phase is Routed,
        Asked::Admit => phase is MoveAsked,
        Asked::Settle => phase is MoveAdmitted,
        Asked::Vacate => phase is Routed || phase is BirthReserved,
    }
}

}

/// Whether the step is proposed over the phase. Any other pair is a conflict, and nothing is written for it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> applies(asked, phase)))]
pub(super) fn is_proposed(asked: Asked, phase: Phase) -> bool {
    match (asked, phase) {
        (Asked::Birth, Phase::Vacant)
        | (Asked::PublishBirth, Phase::BirthReserved)
        | (Asked::Leave, Phase::Routed)
        | (Asked::Admit, Phase::MoveAsked)
        | (Asked::Settle, Phase::MoveAdmitted)
        | (Asked::Vacate, Phase::Routed | Phase::BirthReserved) => true,
        _ => false,
    }
}

/// Whether a route can take another generation. A move that ends needs one that no client has seen.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> held < next))]
pub(super) fn has_next(held: u64, next: u64) -> bool {
    next > held
}

/// Whether the name still leads to the database: the cell bound it at birth, and the source pool serves it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> !born || !serves))]
pub(super) fn is_bound(born: bool, serves: bool) -> bool {
    born && serves
}
