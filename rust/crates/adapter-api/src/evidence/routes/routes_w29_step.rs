//! Which pages of a pool's route feed resume a listing, what a page says of its pool, and which journal tells a move.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the first page of a snapshot says of its pool.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum PoolMark {
    Unmarked,
    Closed,
    Draining,
}

/// The steps of a move that a journal tells.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum MoveStep {
    Moved,
    Reserved,
    Admitted,
    Cancelled,
    Aborted,
}

/// What the answer to an order that retires a pool tells.
#[derive(Clone, Copy)]
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Told {
    Refusal,
    Retired,
    Draining,
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn resumes(cursor: Option<(u64, bool)>, position: u64) -> bool {
    match cursor {
        None => true,
        Some((start, empty)) => start == position && !empty,
    }
}

/// The marks that a page may hold: at most one, and only where the listing begins.
pub(super) open spec fn marked(closed: usize, draining: usize, first: bool) -> Option<PoolMark> {
    if closed == 0 && draining == 0 {
        Some(PoolMark::Unmarked)
    } else if first && closed == 1 && draining == 0 {
        Some(PoolMark::Closed)
    } else if first && closed == 0 && draining == 1 {
        Some(PoolMark::Draining)
    } else {
        None
    }
}

pub(super) open spec fn at_destination(step: MoveStep) -> bool {
    step is Moved || step is Admitted || step is Aborted
}

}

/// Whether an id names a database. No database has the nil id.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> id != 0,
))]
pub(super) fn names_database(id: u128) -> bool {
    id != 0
}

/// Whether a page goes on with the listing of its cursor, which is the position that the listing began at and whether its token is empty.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == resumes(cursor, position),
))]
pub(super) fn resumes_listing(cursor: Option<(u64, bool)>, position: u64) -> bool {
    match cursor {
        None => true,
        Some((start, empty)) => start == position && !empty,
    }
}

/// Whether a page may replace what is held of the pool: it is of this pool, whole, and goes on with the listing.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> named && same_pool && whole && resumed,
))]
pub(super) fn replaces(named: bool, same_pool: bool, whole: bool, resumed: bool) -> bool {
    named && same_pool && whole && resumed
}

/// The mark of a page with so many closed and draining pools, or none when the page contradicts itself.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out == marked(closed, draining, first),
        !first && closed > 0 ==> out is None,
))]
pub(super) fn pool_mark_of(closed: usize, draining: usize, first: bool) -> Option<PoolMark> {
    if closed == 0 && draining == 0 {
        Some(PoolMark::Unmarked)
    } else if !first {
        None
    } else if closed == 1 && draining == 0 {
        Some(PoolMark::Closed)
    } else if closed == 0 && draining == 1 {
        Some(PoolMark::Draining)
    } else {
        None
    }
}

/// Whether the destination tells this step of a move. The source tells the others.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == at_destination(step),
))]
pub(super) fn told_by_destination(step: MoveStep) -> bool {
    match step {
        MoveStep::Moved | MoveStep::Admitted | MoveStep::Aborted => true,
        MoveStep::Reserved | MoveStep::Cancelled => false,
    }
}

/// Whether an answer fits its order. `draining` says that the order began a drain, and `own` that the answer is a receipt of its pool.
/// Draining never proves that a pool retired.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> told is Refusal || (own && (told is Retired || draining)),
        told is Draining && !draining ==> !out,
))]
pub(super) fn answers_order(told: Told, draining: bool, own: bool) -> bool {
    match told {
        Told::Refusal => true,
        Told::Retired => own,
        Told::Draining => draining && own,
    }
}
