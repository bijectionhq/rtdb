//! The weights and ages of a least-recently-used cache.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// What an entry of a stated weight takes from the budget. None is free, so the budget bounds the number of entries.
pub open spec fn charge(weight: usize) -> usize { if weight == 0 { 1 } else { weight } }

// lean-link: weighted_cache = RTDB.System.WeightedCache.stores
pub open spec fn stores_spec(used: nat, requested: nat, capacity: nat) -> bool {
    used + (if requested == 0 { 1 } else { requested }) <= capacity
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == if weight == 0 { 1usize } else { weight }))]
// lean-link: weighted_cache = RTDB.System.WeightedCache.charge
fn charged(weight: usize) -> usize {
    if weight == 0 { 1 } else { weight }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (weight <= capacity)))]
// lean-link: weighted_cache = RTDB.System.WeightedCache.fits
fn is_admissible(weight: usize, capacity: usize) -> bool {
    weight <= capacity
}

/// What a new entry takes, or nothing where it exceeds the whole budget and stays out.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> charge(weight) <= capacity,
    out matches Some(taken) ==> taken == charge(weight),
))]
pub(super) fn admitted(weight: usize, capacity: usize) -> Option<usize> {
    let taken = charged(weight);
    if is_admissible(taken, capacity) { Some(taken) } else { None }
}

/// Whether an entry has to go before one of `weight` fits beside what is `used`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (used + weight > capacity)))]
// lean-link: weighted_cache = RTDB.System.WeightedCache.crowded
pub(super) fn is_crowded(used: usize, weight: usize, capacity: usize) -> bool {
    weight > capacity || used > capacity - weight
}

/// What is used with one more entry. Where [`is_crowded`] is false, the sum is exact.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    used + weight <= usize::MAX ==> out == used + weight,
    used + weight > usize::MAX ==> out == usize::MAX,
))]
pub(super) fn used_with(used: usize, weight: usize) -> usize {
    if weight <= usize::MAX - used { used + weight } else { usize::MAX }
}

/// A stale age carries no charge. Only a removed entry releases bytes.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    removed is None ==> out == used,
    removed matches Some(weight) ==> (weight <= used ==> out + weight == used),
    removed matches Some(weight) ==> (weight > used ==> out == 0),
))]
pub(super) fn after_eviction(used: usize, removed: Option<usize>) -> usize {
    match removed {
        Some(weight) => used_without(used, weight),
        None => used,
    }
}

/// What is used once an entry went.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    weight <= used ==> out == used - weight,
    weight > used ==> out == 0,
))]
pub(super) fn used_without(used: usize, weight: usize) -> usize {
    if weight <= used { used - weight } else { 0 }
}

#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Insertion {
    TooHeavy,
    EvictOldest,
    Store { charged: usize, total: usize },
}

/// Reconsider the same request after each eviction. Only a value that fits carries a new total.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is TooHeavy <==> charge(requested) > capacity,
    out is EvictOldest <==> charge(requested) <= capacity && used + charge(requested) > capacity,
    out is Store <==> used + charge(requested) <= capacity,
    out is Store <==> stores_spec(used as nat, requested as nat, capacity as nat),
    out matches Insertion::Store { charged: taken, total: after } ==>
        taken == charge(requested) && after == used + taken && after <= capacity,
))]
pub(super) fn insertion(used: usize, requested: usize, capacity: usize) -> Insertion {
    let Some(weight) = admitted(requested, capacity) else { return Insertion::TooHeavy; };
    if is_crowded(used, weight, capacity) { return Insertion::EvictOldest; }
    Insertion::Store { charged: weight, total: used_with(used, weight) }
}

/// At exhaustion the live entries take ages one through their count in recency order.
/// The returned base leaves room for the next hit or insertion.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if last == u128::MAX { Some(live as u128) } else { None },
))]
// lean-link: weighted_cache = RTDB.System.WeightedCache.compact
pub(super) fn compact_to(last: u128, live: usize) -> Option<u128> {
    if last == u128::MAX { Some(live as u128) } else { None }
}

/// The caller compacts an exhausted counter before issuing the next age.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    age < u128::MAX ==> out == age + 1,
    age == u128::MAX ==> out == age,
))]
pub(super) fn next_age(age: u128) -> u128 {
    if age < u128::MAX { age + 1 } else { age }
}
