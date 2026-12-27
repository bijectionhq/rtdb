//! What one visit or one route changes in the registry.
//!
//! `verification/verus/w34_c01_steps` mounts this file and `rust/crates/derivation` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The phase of an obligation, without its evidence.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Stage {
    Bound,
    Prepared,
    Published,
    Retired,
}

/// What a repeated registration changes.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Rebind {
    Relocate,
    /// The observed destination settles the publication that was prepared.
    Settle,
    Keep,
    Refuse,
}

/// How a visited destination compares with the obligation that it answers for.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Arrival {
    Admitted,
    WrongBirth,
    UnexpectedHead,
}

/// What a visit says of its destination.
#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Answer {
    Live,
    Deferred { length: usize },
    Retired,
    /// A derivation that has not been reconciled itself.
    Nested,
}

#[derive(Clone, Copy)]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Resolve {
    Settle,
    /// No publication is prepared.
    Keep,
    Refuse,
}

#[cfg(verus_keep_ghost)]
verus! {

/// A route of a registration has a size that every reader of the index takes.
pub(super) open spec fn routable(length: int) -> bool { 0 < length <= 16_384 }

/// What an obligation may still add to the index: its other phase and time, and the rest of a full cursor.
pub(super) open spec fn reserve(progress: int) -> int {
    if progress <= 1024 { 192 + 1024 - progress } else { 192 }
}

/// The index with all its reserves, and the entry of the queue, stays within `most`.
pub(super) open spec fn roomy(used: int, reserved: int, most: int) -> bool { used + reserved + 64 <= most }

/// A publication starts at the generation that the registry holds, which has a successor.
pub(super) open spec fn preparable(admitted: bool, held: u64, generation: u64, retired: bool) -> bool {
    admitted && held == generation && generation < u64::MAX && !retired
}

}

/// Whether the index takes a route of `length` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> routable(length as int)))]
pub(super) fn route_fits(length: usize) -> bool {
    length != 0 && length <= 16_384
}

/// The time of the last visit under a new coverage. Only a retired destination owes no other visit.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    retired ==> out == visited,
    !retired ==> out is None,
))]
pub(super) fn kept_visit(retired: bool, visited: Option<u64>) -> Option<u64> {
    if retired { visited } else { None }
}

/// What a registration changes in the obligation that its destination has. `moved` is none for one that names no former place,
/// and says otherwise whether the obligation stands there and leaves it. `same_place` says whether it is registered as before.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Relocate <==> moved == Some(true) && (stage is Bound || stage is Published),
    out is Settle <==> moved is None && same_place && stage is Prepared,
    out is Keep <==> moved is None && same_place && (stage is Bound || stage is Published),
))]
pub(super) fn rebind(stage: Stage, moved: Option<bool>, same_place: bool) -> Rebind {
    let stands = match moved {
        Some(moved) => moved,
        None => same_place,
    };
    if !stands { return Rebind::Refuse; }
    match stage {
        Stage::Retired => Rebind::Refuse,
        Stage::Prepared => if moved.is_none() { Rebind::Settle } else { Rebind::Refuse },
        Stage::Bound | Stage::Published => if moved.is_none() { Rebind::Keep } else { Rebind::Relocate },
    }
}

/// Whether a destination without an obligation gets one: the index has room for a route, and the destination is new and empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> count < most && !moved && !populated))]
pub(super) fn may_enroll(count: usize, most: usize, moved: bool, populated: bool) -> bool {
    count < most && !moved && !populated
}

/// The bytes that the index keeps free for an obligation whose cursor has `progress` bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == reserve(progress as int)))]
pub(super) fn entry_reserve(progress: usize) -> u64 {
    if progress <= 1024 { 192 + (1024 - progress) as u64 } else { 192 }
}

/// Whether an index of `used` bytes stays within `most` when every obligation in it grows by its reserve.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> roomy(used as int, reserved as int, most as int)))]
pub(super) fn leaves_room(used: u64, reserved: u64, most: u64) -> bool {
    most >= 64 && used <= most - 64 && reserved <= most - 64 - used
}

/// Whether a visit may answer for an obligation. A destination of another birth never does, whatever head it shows.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is WrongBirth <==> !same_birth,
    out is Admitted <==> same_birth && admitted,
))]
pub(super) fn arrival(same_birth: bool, admitted: bool) -> Arrival {
    if !same_birth {
        Arrival::WrongBirth
    } else if admitted {
        Arrival::Admitted
    } else {
        Arrival::UnexpectedHead
    }
}

/// Whether the registry records an answer. An empty destination can only be live, and a deferral needs a cursor that fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    answer is Live ==> out,
    answer matches Answer::Deferred { length } ==> out == (populated && 0 < length <= 1024),
    answer is Retired ==> out == populated,
    answer is Nested ==> !out,
))]
pub(super) fn counts(answer: Answer, populated: bool) -> bool {
    match answer {
        Answer::Live => true,
        Answer::Deferred { length } => populated && length != 0 && length <= 1024,
        Answer::Retired => populated,
        Answer::Nested => false,
    }
}

/// Whether a publication over the destination at `generation` may be prepared.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> preparable(admitted, held, generation, retired)))]
pub(super) fn may_prepare(admitted: bool, held: u64, generation: u64, retired: bool) -> bool {
    admitted && !retired && held == generation && generation != u64::MAX
}

/// What an observed destination does to its obligation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Refuse <==> !admitted || stage is Retired,
    out is Settle <==> admitted && stage is Prepared,
))]
pub(super) fn resolve_step(admitted: bool, stage: Stage) -> Resolve {
    if !admitted { return Resolve::Refuse; }
    match stage {
        Stage::Retired => Resolve::Refuse,
        Stage::Prepared => Resolve::Settle,
        Stage::Bound | Stage::Published => Resolve::Keep,
    }
}

/// A repeated digest alone cannot identify the publishing attempt.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (operation && head && endpoint)))]
pub(super) fn same_attempt(operation: bool, head: bool, endpoint: bool) -> bool {
    operation && head && endpoint
}

/// Do not let an unsuccessful cleanup starve an unvisited live head.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (turn && populated && !visited)))]
pub(super) fn visit_live(turn: bool, populated: bool, visited: bool) -> bool {
    turn && populated && !visited
}
