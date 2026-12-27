//! When the disposal of a dropped database is due.
//!
//! `verification/verus/w35_c06_steps` mounts this file and `rust/crates/writer` verifies it in place.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The epoch stands for a disposal that is due now.
pub open spec fn disposed_at(due: Option<i64>) -> i64 {
    match due { Some(at) => at, None => 0 }
}

}

/// When a disposal is due. One without a time of its own is due now.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == disposed_at(due)))]
pub(super) fn disposal_time(due: Option<i64>) -> i64 {
    match due {
        Some(at) => at,
        None => 0,
    }
}
