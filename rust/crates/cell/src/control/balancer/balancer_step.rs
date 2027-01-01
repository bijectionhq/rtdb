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

/// Only a young observation can defer the next tip read. A clock reversal forces a new baseline.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (0 <= elapsed && elapsed < 20_000),
))]
pub(super) fn defer_tip(elapsed: i64) -> bool {
    elapsed >= 0 && elapsed < 20_000
}

/// A rate needs a positive denominator and a nondecreasing settled position.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        out <==> (20_000 <= elapsed && elapsed <= 120_000 && previous <= tip),
        out ==> elapsed > 0 && 0 <= tip - previous,
))]
pub(super) fn rate_sample(elapsed: i64, previous: u64, tip: u64) -> bool {
    elapsed >= 20_000 && elapsed <= 120_000 && tip >= previous
}

/// Start at the earliest cursor that neither repeats observations nor exceeds the scan budget.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        previous <= out,
        tip <= out + budget,
        out == previous || out + budget == tip,
        previous <= tip ==> out <= tip,
))]
pub(super) fn scan_after(previous: u64, tip: u64, budget: u64) -> u64 {
    if tip > budget && tip - budget > previous { tip - budget } else { previous }
}

/// A placement sample belongs to the minute ending now, including now.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (sampled <= now && now - sampled < 60_000),
))]
pub(super) fn recent_load(sampled: i64, now: i64) -> bool {
    sampled <= now && (now as i128) - (sampled as i128) < 60_000
}

/// Empty pools and missing observations cannot establish capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (samples > 0 && samples == writers),
))]
pub(super) fn complete_load(writers: u64, samples: u64) -> bool {
    writers > 0 && samples == writers
}

/// Readers use followers exclusively when any are live.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures
        followers > 0 ==> out == followers,
        followers == 0 ==> out == writers,
        (out == 0) <==> (followers == 0 && writers == 0),
))]
pub(super) fn read_servers(followers: u64, writers: u64) -> u64 {
    if followers > 0 { followers } else { writers }
}

/// Only complete measurements with a positive target can establish read capacity.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out <==> (samples == writers && writers != 0 && target != 0),
))]
pub(super) fn has_read_capacity(writers: u64, samples: u64, target: u64) -> bool {
    complete_load(writers, samples) && target > 0
}

/// A missing database or an empty list contributes no demand.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures count == Some(out) || (count is None && out == 0),
))]
pub(super) fn load_or_zero(count: Option<u64>) -> u64 {
    match count { Some(n) => n, None => 0 }
}

/// Neither aggregate nor individual demand may wrap to a lower observation.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out >= observed, out >= incoming,
        out <= observed + incoming, out == observed + incoming || out == u64::MAX,
))]
pub(super) fn load_sum(observed: u64, incoming: u64) -> u64 {
    observed.saturating_add(incoming)
}

/// Scale a rate by seconds or servers, capping only when the exact capacity cannot fit.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    ensures out == if rate * units > u64::MAX { u64::MAX as int } else { rate * units },
))]
pub(super) fn capacity_product(rate: u64, units: u64) -> u64 {
    rate.saturating_mul(units)
}

/// Whether a pool can take a database from a loaded one. `accepts` is what its measured load says, and `None` without a measure.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (!is_source && same_domain && accepts == Some(true)),
))]
pub(super) fn takes_database(is_source: bool, same_domain: bool, accepts: Option<bool>) -> bool {
    !is_source && same_domain && match accepts {
        Some(accepts) => accepts,
        None => false,
    }
}
