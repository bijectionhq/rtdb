//! When the authority of a feed's interest ends.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// The microseconds from `now` until an authority that ends at `at` has lapsed, and 0 once it has. It has lapsed at `at` itself,
/// because the expiry of a leaf is exclusive.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures now + out == if at > now { at as int } else { now as int }))]
#[allow(clippy::cast_possible_truncation, clippy::cast_sign_loss, reason = "The difference of two i64, where the first is larger, fits u64.")]
pub(crate) fn micros_until_lapse(at: i64, now: i64) -> u64 {
    if at > now { (at as i128 - now as i128) as u64 } else { 0 }
}
