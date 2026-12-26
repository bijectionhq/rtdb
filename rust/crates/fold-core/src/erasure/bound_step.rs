//! Erasure bounds fit in nanoseconds. Removal planning uses whole microseconds.
//!
//! Verus area `bound_fit`.
#![allow(unexpected_cfgs)]

use rtdb_value::timestamp::Timestamp;

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `asked` lies from `least` through `most`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (least <= asked <= most)))]
pub(super) fn within(asked: u128, least: u128, most: u128) -> bool { least <= asked && asked <= most }

/// Whether a wait, a rewrite and a window fit in `legal`, one after the other.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (inflight + rewrite + window <= legal)))]
#[allow(clippy::arithmetic_side_effects, reason = "Verus proves both differences in range.")]
pub(super) fn fits(inflight: u128, rewrite: u128, window: u128, legal: u128) -> bool {
    inflight <= legal && rewrite <= legal - inflight && window <= legal - inflight - rewrite
}

/// Whether a regime may state these bounds: they fit, and neither the window nor the throughput is zero.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (window > 0 && throughput > 0 && inflight + rewrite + window <= legal),
))]
pub(super) fn admits_regime(inflight: u128, rewrite: u128, window: u128, legal: u128, throughput: u64) -> bool {
    window > 0 && throughput > 0 && fits(inflight, rewrite, window, legal)
}

/// A larger duration already spans the entire timestamp range.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if duration <= u64::MAX { duration as int } else { u64::MAX as int },
))]
pub(super) fn bounded_micros(duration: u128) -> u64 {
    if duration > u64::MAX as u128 { u64::MAX } else { duration as u64 }
}

/// Plan as early as the timestamp range permits.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if time.0 - duration >= i64::MIN { time.0 - duration } else { i64::MIN as int },
))]
pub(super) fn plan_before(time: Timestamp, duration: u128) -> Timestamp {
    time.before_at_the_earliest(bounded_micros(duration))
}

/// Subtract the two budgets separately so that their sum need never fit a machine word.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out.0 == if erase_by.0 - rewrite - window >= i64::MIN { erase_by.0 - rewrite - window } else { i64::MIN as int },
))]
pub(super) fn collection_key(erase_by: Timestamp, rewrite: u128, window: u128) -> Timestamp {
    plan_before(plan_before(erase_by, rewrite), window)
}

/// A window ending beyond the timestamp range includes every key.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == (end matches Some(last) ==> key.0 <= last.0),
))]
pub(super) fn collects(key: Timestamp, end: Option<Timestamp>) -> bool {
    match end {
        Some(last) => key.0 <= last.0,
        None => true,
    }
}

/// An unrepresentable in-flight bound leaves no delivery time.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == if duration <= u64::MAX { duration as int } else { 0int },
))]
pub(super) fn recorded_budget(duration: u128) -> u64 {
    if duration <= u64::MAX as u128 { duration as u64 } else { 0 }
}

/// If arming fails, work missing the erase has no grace period.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    out == match armed { Some(end) => end, None => admission },
))]
pub(super) fn inflight_cutoff(admission: Timestamp, armed: Option<Timestamp>) -> Timestamp {
    match armed {
        Some(end) => end,
        None => admission,
    }
}
