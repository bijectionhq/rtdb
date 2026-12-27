//! What one release does to the weight of a key, and what tells two populations apart.
//!
//! `verification/verus/w32_c05_steps` mounts this file, and its crate verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The weight of a key after a correction.
#[cfg_attr(any(not(verus_keep_ghost), feature = "verus"), derive(Clone, Copy, Debug, PartialEq, Eq))]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), vstd::prelude::verus_verify)]
pub(super) enum Corrected {
    /// The correction takes more than there is, or the sum has no weight.
    Refused,
    /// Nothing of the key is left.
    Emptied,
    Weighs(i64),
}

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn corrected_to(held: int, change: int) -> Corrected {
    let sum = held + change;
    if sum < 0 || sum > i64::MAX {
        Corrected::Refused
    } else if sum == 0 {
        Corrected::Emptied
    } else {
        Corrected::Weighs(sum as i64)
    }
}

pub(super) open spec fn differs(now: int, before: int) -> Option<int> {
    if now == before { None } else { Some(now - before) }
}

}

/// Whether a population may hold a key with this weight.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> weight <= 0))]
pub(super) fn is_weight(weight: i64) -> bool {
    weight > 0
}

/// The weight of a key that a population may not hold.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures
    held matches Some(weight) ==> out == weight,
    held is None ==> out == 0,
))]
pub(super) fn weight_of(held: Option<i64>) -> i64 {
    match held {
        Some(weight) => weight,
        None => 0,
    }
}

/// How much the weight of a key changed, if it did. A population holds no weight below zero, so the difference fits.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 <= now, 0 <= before,
    ensures
        out is None <==> differs(now as int, before as int) is None,
        out matches Some(change) ==> Some(change as int) == differs(now as int, before as int),
))]
pub(super) fn change_of(now: i64, before: i64) -> Option<i64> {
    if now == before { None } else { Some(now - before) }
}

/// The change that takes the whole weight of a key away.
#[cfg_attr(verus_keep_ghost, verus_spec(out =>
    requires 0 < before,
    ensures out + before == 0,
))]
pub(super) fn withdrawal_of(before: i64) -> i64 {
    -before
}

/// Whether one release leads from `prior` to `next`. A correction covers no gap.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> next == prior + 1))]
pub(super) fn is_next_release(prior: u64, next: u64) -> bool {
    prior < u64::MAX && next == prior + 1
}

/// The weight of a key that held `held`, after `change`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == corrected_to(held as int, change as int)))]
pub(super) fn corrected(held: i64, change: i64) -> Corrected {
    if (change > 0 && held > i64::MAX - change) || (change < 0 && held < i64::MIN - change) {
        return Corrected::Refused;
    }
    let sum = held + change;
    if sum < 0 {
        Corrected::Refused
    } else if sum == 0 {
        Corrected::Emptied
    } else {
        Corrected::Weighs(sum)
    }
}
