//! The latest time of an append, and which packets another seat sent.
//!
//! `verification/verus/w41_c06_steps` mounts this file and `rust/crates/log` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// `ceiling` and `behind` more, where neither the wait nor the sum passes the last time there is.
pub open spec fn later(ceiling: int, behind: int) -> int {
    let late = if behind > i64::MAX { i64::MAX as int } else { behind };
    if ceiling + late > i64::MAX { i64::MAX as int } else { ceiling + late }
}

}

/// The latest time that a keeper can stamp an append with this `ceiling`, whose clock may be `behind` late.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out as int == later(ceiling as int, behind as int)))]
pub(super) fn latest_stamp(ceiling: i64, behind: u64) -> i64 {
    let late = if behind > i64::MAX as u64 { i64::MAX } else { behind as i64 };
    if ceiling > 0 && late > i64::MAX - ceiling {
        i64::MAX
    } else {
        ceiling + late
    }
}

/// Whether a packet acknowledges nothing to a seat: another writer minted it, or it is of another log.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures !out <==> same_writer && same_log))]
pub(super) fn is_foreign(same_writer: bool, same_log: bool) -> bool {
    !same_writer || !same_log
}
