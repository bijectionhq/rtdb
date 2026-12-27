//! What a stopwatch reads, and which clock a log is opened with.
//!
//! `verification/verus/w33_c08_steps` mounts this file.

#![forbid(unsafe_code)]
#![allow(unexpected_cfgs)]

#[cfg(verus_keep_ghost)]
use vstd::prelude::*;

#[cfg(verus_keep_ghost)]
verus! {

/// The time `micros` microseconds after `from`. The last instant stands for every later one.
pub(super) open spec fn counted(from: int, micros: int) -> int {
    if from + micros <= i64::MAX { from + micros } else { i64::MAX as int }
}

}

/// What a clock that read `from` shows once `micros` microseconds were measured since.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out == counted(from as int, micros as int)))]
#[allow(
    clippy::cast_possible_truncation, clippy::cast_possible_wrap, clippy::cast_sign_loss,
    reason = "The room above an i64 is not negative and fits u64, and a sum within it fits i64."
)]
pub(super) fn counted_on(from: i64, micros: u128) -> i64 {
    let room = (i64::MAX as i128 - from as i128) as u128;
    if micros <= room { (from as i128 + micros as i128) as i64 } else { i64::MAX }
}

/// Whether a log must take the host's clock from inside its own runtime. A directory needs one that can watch for a handover
/// beside the caller, and a simulated log keeps the clock of its simulation.
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures out <==> directory && !parallel))]
pub(super) fn binds_host_clock(directory: bool, parallel: bool) -> bool {
    directory && !parallel
}
