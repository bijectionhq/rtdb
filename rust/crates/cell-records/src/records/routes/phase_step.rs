//! What one journalled change makes of the route of a database, and which change a pool still takes.
//! Verus area `route_phase`.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Phase {
    Vacant,
    BirthReserved,
    Routed,
    /// Its name goes to another database.
    Replacing,
    /// The source asked for the move.
    MoveAsked,
    /// The destination admitted it.
    MoveAdmitted,
    /// The route leads to the destination, and the order of the move is not settled.
    MovePublished,
}

#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Act {
    Claim,
    ReserveBirth,
    /// Reserves the pool that a prepared fork is in already.
    KeepBirth,
    PublishBirth,
    Replace,
    Reserve,
    Admit,
    AbortAdmitted,
    Cancel,
    /// `settled` says that nobody waits for the outcome of the move.
    Finish { settled: bool },
    Vacate,
}

/// How the generation of the route goes on.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(crate) enum Count { First, Same, Next }

#[cfg(verus_keep_ghost)]
verus! {

pub(crate) open spec fn after(phase: Phase, act: Act) -> Option<Phase> {
    match phase {
        Phase::Vacant => match act {
            Act::Claim => Some(Phase::Routed),
            Act::ReserveBirth | Act::KeepBirth => Some(Phase::BirthReserved),
            _ => None,
        },
        Phase::BirthReserved => match act {
            Act::PublishBirth => Some(Phase::Routed),
            Act::Vacate => Some(Phase::Vacant),
            _ => None,
        },
        Phase::Routed => match act {
            Act::Replace => Some(Phase::Replacing),
            Act::Reserve => Some(Phase::MoveAsked),
            Act::Vacate => Some(Phase::Vacant),
            _ => None,
        },
        Phase::MoveAsked => match act {
            Act::Admit => Some(Phase::MoveAdmitted),
            Act::Cancel => Some(Phase::Routed),
            _ => None,
        },
        Phase::MoveAdmitted => match act {
            Act::Finish { settled } => Some(if settled { Phase::Routed } else { Phase::MovePublished }),
            Act::AbortAdmitted => Some(Phase::Routed),
            _ => None,
        },
        Phase::Replacing | Phase::MovePublished => None,
    }
}

/// Whether the act brings a database into the pool that commits it.
pub(crate) open spec fn enters(act: Act) -> bool {
    act is Claim || act is ReserveBirth || act is Replace || act is Admit
}

}

/// The phase after the act, or `None` where the act does not apply.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == after(phase, act)))]
pub(crate) fn phase_after(phase: Phase, act: Act) -> Option<Phase> {
    match (phase, act) {
        (Phase::Vacant, Act::Claim) => Some(Phase::Routed),
        (Phase::Vacant, Act::ReserveBirth | Act::KeepBirth) => Some(Phase::BirthReserved),
        (Phase::BirthReserved, Act::PublishBirth) => Some(Phase::Routed),
        (Phase::BirthReserved | Phase::Routed, Act::Vacate) => Some(Phase::Vacant),
        (Phase::Routed, Act::Replace) => Some(Phase::Replacing),
        (Phase::Routed, Act::Reserve) => Some(Phase::MoveAsked),
        (Phase::MoveAsked, Act::Admit) => Some(Phase::MoveAdmitted),
        (Phase::MoveAsked, Act::Cancel) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::AbortAdmitted) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::Finish { settled: true }) => Some(Phase::Routed),
        (Phase::MoveAdmitted, Act::Finish { settled: false }) => Some(Phase::MovePublished),
        _ => None,
    }
}

/// The generation after the act. A move that ended either way has a new one, so a client that saw the move knows the end
/// from the start.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Next <==> act is Finish || act is Cancel || act is AbortAdmitted,
    out is First <==> act is Claim || act is ReserveBirth || act is KeepBirth || act is PublishBirth,
))]
pub(crate) fn counted(act: Act) -> Count {
    match act {
        Act::Claim | Act::ReserveBirth | Act::KeepBirth | Act::PublishBirth => Count::First,
        Act::Finish { .. } | Act::Cancel | Act::AbortAdmitted => Count::Next,
        Act::Replace | Act::Reserve | Act::Admit | Act::Vacate => Count::Same,
    }
}

/// Whether a pool commits the act. One that closed takes nobody in, and one that retired keeps no reservation either.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> !(closed && enters(act)) && !(retired && act is KeepBirth),
))]
pub(crate) fn pool_takes(act: Act, closed: bool, retired: bool) -> bool {
    match act {
        Act::Claim | Act::ReserveBirth | Act::Replace | Act::Admit => !closed,
        Act::KeepBirth => !retired,
        _ => true,
    }
}

/// Both helping and proposing must respect the pool restriction of a local caller.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> local_match is None || local_match == Some(true),
))]
pub(super) fn in_scope(local_match: Option<bool>) -> bool {
    match local_match {
        None => true,
        Some(same) => same,
    }
}

/// Check the slot before consuming the nonce in the page's set of confirmed intents.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> same_nonce && same_pool,
))]
pub(super) fn confirms(same_nonce: bool, same_pool: bool) -> bool {
    same_nonce && same_pool
}

/// The first position is the successor of the settled tip.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> first + offset <= u64::MAX,
    out matches Some(position) ==> position == first + offset,
))]
pub(super) fn page_position(first: u64, offset: u64) -> Option<u64> {
    if offset > u64::MAX - first { None } else { Some(first + offset) }
}
