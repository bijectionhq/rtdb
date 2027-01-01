//! What a stopwatch reads.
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

/// A build as its starter hears of it: what was built stays with the thread, and only the failure leaves it.
#[cfg(any(feature = "sim", verus_keep_ghost))]
#[cfg_attr(verus_keep_ghost, verus_spec(out => ensures match built {
    Ok(made) => out.0 == Some(made) && out.1 == Ok::<(), E>(()),
    Err(error) => out.0 is None && out.1 == Err::<(), E>(error),
}))]
pub(super) fn reported<T, E>(built: Result<T, E>) -> (Option<T>, Result<(), E>) {
    match built {
        Ok(made) => (Some(made), Ok(())),
        Err(error) => (None, Err(error)),
    }
}
