//! How far ahead the horizon of a retry key may lie when its birth is bound, before the writer has judged the key.
//!
//! `verification/verus/binding_horizon` mounts this file.

#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

/// Whether `horizon` lies at most `ahead` microseconds after `wall`.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == (horizon - wall <= ahead)))]
pub(super) fn is_within(horizon: i64, wall: i64, ahead: u64) -> bool {
    horizon as i128 - wall as i128 <= ahead as i128
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_horizon_is_judged_over_the_whole_range_of_time() {
        assert!(is_within(7, 2, 5) && !is_within(8, 2, 5) && is_within(-9, 2, 0));
        assert!(!is_within(i64::MAX, i64::MIN, u64::MAX - 1) && is_within(i64::MAX, i64::MIN, u64::MAX));
    }
}
