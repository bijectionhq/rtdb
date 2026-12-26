//! Decisions for the pool journal, its snapshot and retirement receipts.
#![allow(unexpected_cfgs)]
#![forbid(unsafe_code)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn snapshot_whole_spec(unread: usize) -> bool {
    unread == 0
}

pub(super) open spec fn pool_mark_spec(same_pool: bool, position: u64, covered: u64) -> bool {
    same_pool && position > 0 && position <= covered
}

pub(super) open spec fn route_listed_spec(same_pool: bool, position: u64, generation: u64) -> bool {
    same_pool && position > 0 && generation > 0
}

pub(super) open spec fn continuation_moves_spec(empty: bool, repeated: bool) -> bool {
    !empty && !repeated
}

pub(super) open spec fn expiry_valid_spec(same_pool: bool, after: u64, floor: u64) -> bool {
    same_pool && after + 1 < floor
}

pub(super) open spec fn position_follows_spec(position: u64, entry: u64) -> bool {
    position + 1 == entry
}

pub(super) open spec fn pool_event_spec(unnamed: bool, generation: u64, same_pool: bool) -> bool {
    unnamed && generation == 0 && same_pool
}

pub(super) open spec fn route_assigned_spec(generation: u64) -> bool {
    generation > 0
}

pub(super) open spec fn claim_valid_spec(generation: u64, same_pool: bool) -> bool {
    generation == 1 && same_pool
}

pub(super) open spec fn move_generation_spec(generation: u64) -> bool {
    generation > 1
}

pub(super) open spec fn journal_side_spec(destination: bool, to_here: bool, from_here: bool) -> bool {
    if destination { to_here } else { from_here }
}

pub(super) open spec fn movement_valid_spec(
    distinct: bool, from_pool: bool, to_pool: bool, own_side: bool,
) -> bool {
    distinct && from_pool && to_pool && own_side
}

pub(super) open spec fn receipt_valid_spec(same_pool: bool, position: u64) -> bool {
    same_pool && position > 0
}

} // verus!

/// Whether RTDB could read each route of a snapshot page. An unread route can belong to the pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == snapshot_whole_spec(unread),
    unread > 0 ==> !out,
))]
pub(super) fn snapshot_whole(unread: usize) -> bool {
    unread == 0
}

/// Whether a closed or draining mark is of this pool, at a journal position that the snapshot covers.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == pool_mark_spec(same_pool, position, covered),
    position == 0 ==> !out,
    position > covered ==> !out,
))]
pub(super) fn pool_mark(same_pool: bool, position: u64, covered: u64) -> bool {
    same_pool && position > 0 && position <= covered
}

/// Whether a listed route is of this pool and was ever assigned.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == route_listed_spec(same_pool, position, generation),
    !same_pool ==> !out,
    generation == 0 ==> !out,
))]
pub(super) fn route_listed(same_pool: bool, position: u64, generation: u64) -> bool {
    same_pool && position > 0 && generation > 0
}

/// Whether a continuation lists further: it is a token, and not the one that was asked with.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == continuation_moves_spec(empty, repeated),
    repeated ==> !out,
))]
pub(super) fn continuation_moves(empty: bool, repeated: bool) -> bool {
    !empty && !repeated
}

/// Whether an expired cursor really fell below the retained journal of this pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == expiry_valid_spec(same_pool, after, floor),
    after == u64::MAX ==> !out,
    after >= floor ==> !out,
))]
pub(super) fn expiry_valid(same_pool: bool, after: u64, floor: u64) -> bool {
    same_pool && after < u64::MAX && after + 1 < floor
}

/// Whether an entry stands at the next journal position, so that none was skipped.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == position_follows_spec(position, entry),
    position >= entry ==> !out,
))]
pub(super) fn position_follows(position: u64, entry: u64) -> bool {
    position < u64::MAX && position + 1 == entry
}

/// Whether an event of a pool names no database and stands in the journal of its own pool.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == pool_event_spec(unnamed, generation, same_pool),
    generation > 0 ==> !out,
    !same_pool ==> !out,
))]
pub(super) fn pool_event(unnamed: bool, generation: u64, same_pool: bool) -> bool {
    unnamed && generation == 0 && same_pool
}

/// Whether a route has a generation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == route_assigned_spec(generation),
    generation == 0 ==> !out,
))]
pub(super) fn route_assigned(generation: u64) -> bool {
    generation > 0
}

/// Whether a claim is the first route of a database, into the pool of this journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == claim_valid_spec(generation, same_pool),
    generation != 1 ==> !out,
    out ==> route_assigned_spec(generation),
))]
pub(super) fn claim_valid(generation: u64, same_pool: bool) -> bool {
    generation == 1 && same_pool
}

/// Whether a move follows an earlier route.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == move_generation_spec(generation),
    out ==> route_assigned_spec(generation),
    generation == 1 ==> !out,
))]
pub(super) fn move_generation(generation: u64) -> bool {
    generation > 1
}

/// Whether a move stands in the journal of the side that reports it: the destination or the source.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == journal_side_spec(destination, to_here, from_here),
    destination ==> out == to_here,
    !destination ==> out == from_here,
))]
pub(super) fn journal_side(destination: bool, to_here: bool, from_here: bool) -> bool {
    if destination { to_here } else { from_here }
}

/// Whether a move goes from one data pool to another, in the right journal.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == movement_valid_spec(distinct, from_pool, to_pool, own_side),
    !distinct ==> !out,
    !own_side ==> !out,
))]
pub(super) fn movement_valid(distinct: bool, from_pool: bool, to_pool: bool, own_side: bool) -> bool {
    distinct && from_pool && to_pool && own_side
}

/// Whether a receipt is of the asked pool and names its journal position.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == receipt_valid_spec(same_pool, position),
    !same_pool ==> !out,
    position == 0 ==> !out,
))]
pub(super) fn receipt_valid(same_pool: bool, position: u64) -> bool {
    same_pool && position > 0
}
