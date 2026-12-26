//! Which class work goes on, and when an operator hears of a failure.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {
/// Whether `after` has passed from `since` to `now`.
pub open spec fn passed(since: i64, now: i64, after: i64) -> bool {
    now - since >= after
}
}

/// Whether an operator hears again of what fails since `since`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> passed(since, now, after)))]
pub(super) fn is_overdue(since: i64, now: i64, after: i64) -> bool {
    now as i128 - since as i128 >= after as i128
}

/// Whether the first look at the membership comes without a wait for a change.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> !seen,
))]
pub(super) fn first_look(seen: bool) -> bool {
    !seen
}

/// A failure is remembered while either of two scans in a row finds its work.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures !out <==> (!before && !now),
))]
pub(super) fn still_waits(before: bool, now: bool) -> bool {
    before || now
}

/// Whether the work of a class carries on the move of `order`. The retirement of a pool names no order.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> work == Some(order)))]
pub(super) fn carries_on(work: Option<u128>, order: u128) -> bool {
    match work {
        Some(named) => named == order,
        None => false,
    }
}

/// Only the first ranked member balances a class: this process, on this node.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (same_instance && same_node),
))]
pub(super) fn leads(same_instance: bool, same_node: bool) -> bool {
    same_instance && same_node
}

/// Whether the record of a class already names `own` as its holder. Without a record nobody holds it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> holder == Some(own)))]
pub(super) fn holds_class(holder: Option<u128>, own: u128) -> bool {
    match holder {
        Some(holder) => holder == own,
        None => false,
    }
}

/// Whether a pool still has databases to give away.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (draining && !retired),
))]
pub(super) fn drains(draining: bool, retired: bool) -> bool {
    draining && !retired
}

/// A fork that is not published yet stays in the pool that its birth reserves.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (reserved && hidden),
))]
pub(super) fn is_unborn_fork(reserved: bool, hidden: bool) -> bool {
    reserved && hidden
}

/// Whether the route of a birth name still leads to the database `db`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> routed == Some(db)))]
pub(super) fn leads_to(routed: Option<u128>, db: u128) -> bool {
    match routed {
        Some(routed) => routed == db,
        None => false,
    }
}

/// From so many moves that were given back in a row on, an operator hears of each one.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> (times >= from)))]
pub(super) fn is_told(times: u32, from: u32) -> bool {
    times >= from
}
