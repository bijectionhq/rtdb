//! The millisecond containing a partner import deadline, including times before the epoch.
//!
//! `verification/verus/w42_a07_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

pub(super) open spec fn in_millisecond(millis: i64, micros: i64) -> bool {
    millis as int * 1_000 <= (micros as int) < (millis as int + 1) * 1_000
}

}

#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures in_millisecond(out, micros)))]
pub(super) fn import_millis(micros: i64) -> i64 {
    if micros >= 0 {
        ((micros as u64) / 1_000) as i64
    } else {
        // Count backwards from the last microsecond before zero, even at i64::MIN.
        let distance = (-(micros + 1)) as u64;
        let whole = (distance / 1_000) as i64;
        -whole - 1
    }
}
