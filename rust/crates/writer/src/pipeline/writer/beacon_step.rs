//! When an idle writer appends a Beacon to witness time.
//!
//! A reader that waits for a time, and a receipt that waits for its horizon, both need a lower bound of time on the
//! committed head. The keepers answer an interval: the time is at least `lower` and at most `upper`. A Beacon is appended
//! only where `lower` moves the head's bound, and for a receipt only where it reaches the horizon.
//! `verification/verus/beacon_step` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// What the writer does with the keepers' interval for a receipt's horizon.
#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_verify)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum HorizonStep {
    /// The Beacon witnesses a time at or past the horizon.
    Append,
    /// The horizon may have passed, and the keepers cannot say so yet.
    RetrySoon,
    /// The horizon is still ahead, or no later bound can be recorded.
    NotDue,
}

#[cfg(verus_keep_ghost)]
verus! {

/// No Beacon records the last two instants, so a later one always has room above it.
pub open spec fn recordable(lower: i64) -> bool { lower < i64::MAX - 1 }

pub(super) open spec fn judged(horizon: i64, floor: i64, lower: i64, upper: i64) -> HorizonStep {
    if !recordable(lower) {
        HorizonStep::NotDue
    } else if horizon <= lower && floor < lower {
        HorizonStep::Append
    } else if horizon <= upper {
        HorizonStep::RetrySoon
    } else {
        HorizonStep::NotDue
    }
}

} // verus!

/// Whether a reader at `after` that waits for `through` needs one more record on a head at `top`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (after <= top && top < through)))]
pub(super) fn asks_owner_time(after: u64, top: u64, through: u64) -> bool {
    after <= top && top < through
}

/// Whether a Beacon at `lower` moves the bound `floor` that the head already witnesses.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (floor < lower && recordable(lower))))]
pub(super) fn moves_witness(floor: i64, lower: i64) -> bool {
    floor < lower && lower < i64::MAX - 1
}

/// Whether the bound that the next record folds moves the head's. Without one, a Beacon would witness nothing new.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out <==> (pending matches Some(lower) && floor < lower && recordable(lower)),
))]
pub(super) fn raises_witness(pending: Option<i64>, floor: i64) -> bool {
    let Some(lower) = pending else { return false };
    moves_witness(floor, lower)
}

/// Whether a writer that appended nothing for `idle` may append a Beacon, at most one in each `interval`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> idle < interval))]
pub(super) fn has_rested(idle: u128, interval: u128) -> bool {
    idle >= interval
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == judged(horizon, floor, lower, upper)))]
pub(super) fn horizon_step(horizon: i64, floor: i64, lower: i64, upper: i64) -> HorizonStep {
    if lower >= i64::MAX - 1 { return HorizonStep::NotDue; }
    if horizon <= lower && moves_witness(floor, lower) { return HorizonStep::Append; }
    if horizon <= upper { HorizonStep::RetrySoon } else { HorizonStep::NotDue }
}

/// Whether the bound `lo` reaches the horizon. A head that witnessed nothing reaches none.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (lo is Some && lo->0 >= horizon)))]
pub(super) fn reaches_horizon(lo: Option<i64>, horizon: i64) -> bool {
    match lo {
        Some(lo) => lo >= horizon,
        None => false,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out >= system,
    out == (match witness { Some(lo) => if lo >= system { lo } else { system }, None => system }),
))]
pub(super) fn head_floor(witness: Option<i64>, system: i64) -> i64 {
    match witness {
        Some(lo) if lo > system => lo,
        _ => system,
    }
}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out is Some <==> (committed is Some && committed->Some_0 > floor),
    out is Some ==> out == committed,
))]
pub(super) fn idle_mark(committed: Option<i64>, floor: i64) -> Option<i64> {
    match committed {
        Some(lo) if floor < lo => Some(lo),
        _ => None,
    }
}
