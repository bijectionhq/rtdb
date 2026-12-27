//! What a wait counts as where its clock or the clock's rate gives no bound.
//!
//! `verification/verus/w36_c09_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// A count of microseconds as 64 bits hold it.
pub open spec fn capped(micros: int) -> int { if micros <= u64::MAX { micros } else { u64::MAX as int } }

/// The least time that has passed for certain.
pub open spec fn at_least(bound: Option<u64>) -> u64 {
    match bound { Some(passed) => passed, None => 0 }
}

/// The most time that can have passed.
pub open spec fn at_most(bound: Option<u64>) -> u64 {
    match bound { Some(passed) => passed, None => u64::MAX }
}

}

/// The microseconds that the clock counted, or the greatest count where they exceed it.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == capped(micros as int)))]
pub(super) fn counted_us(micros: u128) -> u64 {
    if micros <= u64::MAX as u128 { micros as u64 } else { u64::MAX }
}

/// Without a lower bound, no time has passed for certain.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_least(bound)))]
pub(super) fn least_passed(bound: Option<u64>) -> u64 {
    match bound {
        Some(passed) => passed,
        None => 0,
    }
}

/// Without an upper bound, any time can have passed.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == at_most(bound)))]
pub(super) fn most_passed(bound: Option<u64>) -> u64 {
    match bound {
        Some(passed) => passed,
        None => u64::MAX,
    }
}
